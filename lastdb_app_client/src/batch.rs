//! Lists longer than one call holds: reads in calls of at most 64, mutations in safe batches.

use std::fmt;
use std::fs::File;
use std::io::Read as _;
use std::ops::Range;

use lastdb_api::limits::{APP_MAX_BODY_BYTES, MAX_MUTATIONS, READS_PER_REQUEST};
use lastdb_api::{ErrorCode, ReadItem, ReadResult, WriteItem, WriteReply};

use crate::client::Client;
use crate::error::{Error, Result};
use crate::retry::{fail_on_busy, retry_busy, Retry};

/// The most mutations `write_many` puts in one write call: 64 matches the read list
/// and keeps each call short on a loaded node, well under `limits::MAX_MUTATIONS`.
pub const MUTATIONS_PER_BATCH: usize = 64;

/// The most serialized bytes the client puts in one write call. The node refuses a body above
/// `limits::APP_MAX_BODY_BYTES` (`too_large`); half of that leaves room. One mutation above it
/// goes alone.
pub const BATCH_BYTES: usize = APP_MAX_BODY_BYTES / 2;

const _: () = assert!(MUTATIONS_PER_BATCH <= MAX_MUTATIONS);

/// One call of a split write: the mutations it held (positions in the list given) and its reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenBatch {
    pub mutations: Range<usize>,
    pub written: WriteReply,
}

/// Every batch of a split write that the node accepted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SplitWritten {
    pub batches: Vec<WrittenBatch>,
}

impl SplitWritten {
    /// The revisions of the applied batches, one for each mutation, in list order. A batch that
    /// became a proposal (`WriteReply::Pending`) has none.
    #[must_use]
    pub fn revisions(&self) -> Vec<String> {
        self.batches
            .iter()
            .filter_map(|batch| match &batch.written {
                WriteReply::Applied(applied) => Some(applied.revisions.iter().cloned()),
                WriteReply::Pending(_) => None,
            })
            .flatten()
            .collect()
    }
}

/// A split write that stopped. The batches in `written` are on the node and stay there: a split
/// list is NOT atomic. `failed` is the batch the node refused (or whose reply did not arrive: after
/// a transport error its outcome is unknown, read the records before you write them again).
/// `not_attempted` was never sent.
#[derive(Debug)]
pub struct SplitWriteError {
    pub written: Vec<WrittenBatch>,
    pub failed: Range<usize>,
    pub not_attempted: Range<usize>,
    pub error: Error,
}

impl SplitWriteError {
    /// Where a second `write_many` starts when the failed batch did not take effect: the first
    /// mutation of the failed batch. True for a busy refusal (the node changed nothing). Not for a
    /// conflict you have not resolved, and not after a transport error.
    #[must_use]
    pub fn resume_at(&self) -> usize {
        self.failed.start
    }

    /// For a conflict, the position in the WHOLE list of the mutation whose condition failed
    /// (the node counts inside the failed batch).
    #[must_use]
    pub fn conflict_index(&self) -> Option<usize> {
        let index = self.error.api().and_then(|api| api.error.index)?;
        Some(self.failed.start + index)
    }
}

impl fmt::Display for SplitWriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "split write stopped: {} batch(es) written, mutations {}..{} failed ({}), {}..{} not sent",
            self.written.len(),
            self.failed.start,
            self.failed.end,
            self.error,
            self.not_attempted.start,
            self.not_attempted.end
        )
    }
}

impl std::error::Error for SplitWriteError {}

impl Client {
    /// Any number of reads, in calls of at most `limits::READS_PER_REQUEST`, one result for each
    /// read in the order given. An empty list gives an empty list. Each call is run through
    /// [`retry_busy`] with `retry`, a busy item of the list included; reading again is always safe.
    /// A failed read of another kind stays a [`ReadResult::Error`] in its place.
    ///
    /// # Errors
    /// The refusal of a whole call, after the retries; no results are returned then.
    pub fn read_many(&self, reads: &[ReadItem], retry: Retry) -> Result<Vec<ReadResult>> {
        let mut results = Vec::with_capacity(reads.len());
        for chunk in reads.chunks(READS_PER_REQUEST) {
            results.extend(retry_busy(retry, || fail_on_busy(self.read(chunk)?))?);
        }
        Ok(results)
    }

    /// Any number of mutations, in order, in batches of at most [`MUTATIONS_PER_BATCH`] mutations
    /// and [`BATCH_BYTES`] bytes. THE LIST IS NOT ATOMIC. The node commits one call all or nothing,
    /// so each batch is atomic and the list is not: when batch 3 fails, batches 1 and 2 are
    /// written and stay. The call stops at the first failed batch and says which batches were
    /// written, which failed and which were never sent ([`SplitWriteError`]). A list that must
    /// commit as one has to fit in one [`Client::write`].
    ///
    /// A batch refused as busy is sent again with `retry` (the node changed nothing; see
    /// [`retry_busy`]). Every batch carries a fresh `Idempotency-Key`, so a resend that may be a
    /// proposal is signed once. A conflict, any other refusal and a transport error are not sent again.
    ///
    /// An empty list writes nothing and returns no batches.
    ///
    /// # Errors
    /// [`SplitWriteError`] (boxed: it is large), with the batches already written.
    pub fn write_many(
        &self,
        mutations: &[WriteItem],
        retry: Retry,
    ) -> std::result::Result<SplitWritten, Box<SplitWriteError>> {
        let mut done = SplitWritten::default();
        let mut single_only = false;
        for batch in plan(mutations) {
            if single_only {
                send_single_mutations(self, mutations, batch, retry, &mut done)?;
                continue;
            }
            let (start, end) = (batch.start, batch.end);
            let key = idempotency_key();
            let result = retry_busy(retry, || self.write(&mutations[start..end], key.as_deref()));
            match result {
                Ok(written) => done.batches.push(WrittenBatch {
                    mutations: batch,
                    written,
                }),
                Err(error) if batch.len() > 1 && is_single_mutation_proposal_refusal(&error) => {
                    single_only = true;
                    send_single_mutations(self, mutations, batch, retry, &mut done)?;
                }
                Err(error) => {
                    return Err(Box::new(SplitWriteError {
                        written: done.batches,
                        not_attempted: end..mutations.len(),
                        failed: batch,
                        error,
                    }))
                }
            }
        }
        Ok(done)
    }
}

fn is_single_mutation_proposal_refusal(error: &Error) -> bool {
    error.api().is_some_and(|api| {
        api.status == 400
            && api.error.code == ErrorCode::InvalidRequest
            && api.error.message.contains("send one mutation")
    })
}

fn send_single_mutations(
    client: &Client,
    mutations: &[WriteItem],
    range: Range<usize>,
    retry: Retry,
    done: &mut SplitWritten,
) -> std::result::Result<(), Box<SplitWriteError>> {
    for index in range {
        let key = idempotency_key();
        let result = retry_busy(retry, || {
            client.write(&mutations[index..=index], key.as_deref())
        });
        match result {
            Ok(written) => done.batches.push(WrittenBatch {
                mutations: index..index + 1,
                written,
            }),
            Err(error) => {
                return Err(Box::new(SplitWriteError {
                    written: std::mem::take(&mut done.batches),
                    not_attempted: (index + 1)..mutations.len(),
                    failed: index..index + 1,
                    error,
                }));
            }
        }
    }
    Ok(())
}

/// The batches of a list: runs of mutations, each at most [`MUTATIONS_PER_BATCH`] mutations and
/// [`BATCH_BYTES`] bytes (one larger mutation is a batch of its own).
fn plan(mutations: &[WriteItem]) -> Vec<Range<usize>> {
    let mut batches = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (at, mutation) in mutations.iter().enumerate() {
        let size = serde_json::to_vec(mutation).map_or(0, |body| body.len());
        if at > start && (at - start == MUTATIONS_PER_BATCH || bytes + size > BATCH_BYTES) {
            batches.push(start..at);
            (start, bytes) = (at, 0);
        }
        bytes += size;
    }
    if start < mutations.len() {
        batches.push(start..mutations.len());
    }
    batches
}

/// A random lowercase UUID (version 4) from the system, or `None` when it cannot be read.
fn idempotency_key() -> Option<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")
        .ok()?
        .read_exact(&mut bytes)
        .ok()?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Some(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}
