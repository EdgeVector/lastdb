//! Log segments on the relay (`docs/designs/relay-protocol.md`, "Log segments"): the append of
//! one, and a `log.read` whose segments are fetched and opened in place.

use std::collections::BTreeSet;

use mutation_log::{named_blobs, SignedEntry};
use relay_protocol::{
    decode_segment, error_fields, ErrorCode, LogAppend, LogAppendRequest, LogRead, LogReadAnswer,
    LogReadRequest, ReadItem, SegmentAppend, SegmentEntries, SegmentRef, MAX_SEGMENT_BYTES,
};

use futures::{FutureExt, StreamExt};

use super::{append_counts, CallError, RelayClient, BEHIND_THE_TRIM};

/// Segments of one page asked for at once. A page can hold one segment for each entry, and a reader
/// after an old snapshot reads thousands of them, so the time of a read is the round trips it
/// waits for one after another. The pages of all reads share the slots of `fetch_bytes`.
const SEGMENT_FETCHES: usize = relay_transfer::SMALL_DOWNLOADS;

/// A gap on a log read must be distinguished from failures of unrelated blobs or routes.
#[derive(Debug)]
pub(in crate::log_sync) enum LogReadError {
    /// A relay refusal can name only the page. A missing segment download names its last entry.
    Missing {
        through: Option<u64>,
        message: String,
    },
    Trimmed(String),
    Other(String),
    /// The relay call failed. The original [`CallError`] keeps transport and status.
    Relay(CallError),
}

impl LogReadError {
    fn from_read(error: CallError) -> Self {
        if error
            .refusal(410)
            .is_some_and(|answer| answer.code == ErrorCode::Trimmed)
        {
            Self::Trimmed(error.message)
        } else if error.refusal(404).is_some_and(|answer| {
            answer.code == ErrorCode::NotFound && answer.field == error_fields::SEGMENT_SHA256
        }) {
            Self::Missing {
                through: None,
                message: error.message,
            }
        } else {
            Self::Relay(error)
        }
    }
}

impl From<String> for LogReadError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<LogReadError> for String {
    fn from(error: LogReadError) -> Self {
        match error {
            LogReadError::Trimmed(message) => format!("{BEHIND_THE_TRIM}: {message}"),
            LogReadError::Missing { message, .. } | LogReadError::Other(message) => message,
            LogReadError::Relay(error) => error.message,
        }
    }
}

impl From<LogReadError> for CallError {
    fn from(error: LogReadError) -> Self {
        match error {
            LogReadError::Relay(error) => error,
            other => Self::text(String::from(other)),
        }
    }
}

/// One entry returned by [`RelayClient::read_page`].
pub(in crate::log_sync) struct ReadEntry {
    pub(in crate::log_sync) entry: SignedEntry,
    /// Stored JSON byte length when returned inline; `0` when unpacked from a segment blob.
    pub(in crate::log_sync) inline_bytes: u64,
    /// Last position of the containing segment, or this entry for inline storage.
    pub(in crate::log_sync) stored_through: u64,
}

/// One page of a `log.read`.
pub(in crate::log_sync) struct Page {
    /// The entries in stream order, those of a segment in its place.
    pub(in crate::log_sync) entries: Vec<ReadEntry>,
    pub(in crate::log_sync) cursor: Option<String>,
    /// Last position and digest of each segment on this page.
    pub(in crate::log_sync) segments: Vec<(u64, String)>,
    /// Blobs named by the omitted prefix of the first segment. That segment
    /// can remain stored when a snapshot ends inside it.
    pub(in crate::log_sync) omitted_named: BTreeSet<String>,
    /// An omitted segment entry has a label or level this node cannot interpret.
    pub(in crate::log_sync) omitted_unknown: bool,
    /// Wait for an upgrade at this position, even if the relay lists a later head.
    pub(in crate::log_sync) unsupported: bool,
}

impl Page {
    /// Files from a skipped prefix are still live while the segment crosses the snapshot.
    fn add_segment_entry(&mut self, entry: SignedEntry, from: u64, last_seq: u64) {
        if entry.header().seq >= from {
            self.entries.push(ReadEntry {
                entry,
                inline_bytes: 0,
                stored_through: last_seq,
            });
        } else {
            self.omitted_unknown |=
                entry.needs_newer().is_some() || entry.not_understood_label().is_some();
            self.omitted_named
                .extend(named_blobs(&entry).iter().map(mutation_log::Hex32::to_hex));
        }
    }
}

impl RelayClient {
    /// Append a log segment of `entries`, consecutive entries of this node's stream, whose bytes
    /// the caller put on the relay as the blob the segment names. Answers `(stored, duplicate)`
    /// in entries, like [`Self::append`].
    pub(in crate::log_sync) async fn append_segment(
        &self,
        database_id: &str,
        segment: &SegmentAppend,
        entries: &[&SignedEntry],
    ) -> Result<(u64, u64), CallError> {
        let request = LogAppendRequest::segment(database_id.to_owned(), segment.clone());
        let (answer, _) = self.call_tracked::<LogAppend>(&request).await?;
        let (stored, duplicate) = append_counts(answer, entries.len() as u64);
        if let Some(usage) = &self.usage {
            usage
                .entries_accepted(database_id, entries, stored.saturating_add(duplicate), true)
                .map_err(CallError::text)?;
        }
        Ok((stored, duplicate))
    }

    /// Count `entries`, which the relay holds already in a segment, in the usage ledger. An entry
    /// the ledger counted already is skipped, so a repeat changes nothing.
    pub(in crate::log_sync) fn segment_entries_held(
        &self,
        database_id: &str,
        entries: &[&SignedEntry],
    ) -> Result<(), String> {
        match &self.usage {
            Some(usage) => usage.entries_accepted(database_id, entries, entries.len() as u64, true),
            None => Ok(()),
        }
    }

    /// [`Self::read`], with the digests of the log segments that held the entries. A segment
    /// is fetched and opened here, so a caller sees the entries it holds as if they were stored
    /// one by one. On a read of one device from `from_seq`, the entries of the first segment
    /// below `from_seq` are left out.
    pub(in crate::log_sync) async fn read_page(
        &self,
        database_id: &str,
        signer: &str,
        stream: Option<&str>,
        from_seq: u64,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<Page, LogReadError> {
        let request = read_request(database_id, signer, stream, from_seq, cursor, limit);
        let answer = self.list_page(&request).await?;
        self.open_page(answer, signer, stream, from_seq).await
    }

    /// The items of one page, with no segment fetched yet.
    pub(in crate::log_sync) async fn list_page(
        &self,
        request: &LogReadRequest,
    ) -> Result<LogReadAnswer, LogReadError> {
        self.call_tracked::<LogRead>(request)
            .await
            .map(|(answer, _)| answer)
            .map_err(LogReadError::from_read)
    }

    /// The page of the `answer` to a read from `from_seq`, with its segments fetched and opened.
    pub(in crate::log_sync) async fn open_page(
        &self,
        answer: LogReadAnswer,
        signer: &str,
        stream: Option<&str>,
        from_seq: u64,
    ) -> Result<Page, LogReadError> {
        let LogReadAnswer {
            entries: items,
            cursor: next,
        } = answer;
        let skip_below = stream.is_some().then_some(from_seq);
        // The segments of the page are fetched a few at a time, and opened in their place.
        // The futures are made and boxed before the stream, so that no closure is part of its
        // type: a closure there fails the `Send` check of the spawned sync turn for every
        // lifetime.
        let mut page = Page {
            entries: Vec::with_capacity(items.len()),
            cursor: next,
            segments: Vec::new(),
            omitted_named: BTreeSet::new(),
            omitted_unknown: false,
            unsupported: false,
        };
        let fetches: Vec<_> = items
            .into_iter()
            .map(|item| self.open_item(item, signer, stream).boxed())
            .collect();
        // A later download error must not hide an earlier item that needs an upgrade.
        let mut results = futures::stream::iter(fetches)
            .buffered(SEGMENT_FETCHES)
            .enumerate();
        while let Some((index, result)) = results.next().await {
            let (item, opened) = result?;
            match item {
                ReadItem::Entry { entry } => {
                    let inline_bytes = entry.frame().len() as u64;
                    page.entries.push(ReadEntry {
                        stored_through: entry.header().seq,
                        entry: *entry,
                        inline_bytes,
                    });
                }
                ReadItem::Segment { segment } => {
                    let Some(opened) = opened else {
                        continue;
                    };
                    let from = if index == 0 {
                        skip_below.unwrap_or(0)
                    } else {
                        0
                    };
                    for entry in opened.entries {
                        page.add_segment_entry(entry, from, segment.last_seq);
                    }
                    page.segments.push((segment.last_seq, segment.blob_id));
                    // A frame of a format this build does not know: the stream waits there, as
                    // at an item of an unknown kind.
                    if let Some(format) = opened.stopped_at_format {
                        tracing::warn!(
                            target: "lastdbd::log_sync",
                            format,
                            "a log segment holds a frame of a format this LastDB does not \
                             understand; its stream waits there until an upgrade"
                        );
                        page.cursor = None;
                        page.unsupported = true;
                        break;
                    }
                }
                // An item of a kind this build does not know: the page ends before it and has
                // no next page, so the stream reads as ending there. The next turn asks again
                // from the same place, and a build that knows the kind reads on.
                ReadItem::Unknown => {
                    page.cursor = None;
                    page.unsupported = true;
                    break;
                }
            }
        }
        Ok(page)
    }

    /// Return the item alongside its decoded segment, if any.
    async fn open_item(
        &self,
        item: ReadItem,
        signer: &str,
        stream: Option<&str>,
    ) -> Result<(ReadItem, Option<SegmentEntries>), LogReadError> {
        let ReadItem::Segment { segment } = &item else {
            return Ok((item, None));
        };
        if segment.signer != signer || stream.is_some_and(|device| device != segment.stream) {
            return Err(LogReadError::Other(
                "the relay returned a segment for another stream".into(),
            ));
        }
        let opened = self
            .open_segment(segment)
            .await
            .map_err(|error| match error {
                LogReadError::Missing { message, .. } => LogReadError::Missing {
                    through: stream.map(|_| segment.last_seq),
                    message,
                },
                other => other,
            })?;
        Ok((item, Some(opened)))
    }

    /// The entries of a log segment, after a check that the blob holds exactly the entries the
    /// relay named: that stream, `first_seq` through `last_seq` in order, the last with id
    /// `last_entry_id`. The signatures and the chain are the caller's to check, as for any entry.
    /// An entry of a label this build does not know is an entry like the others here: the
    /// reader of the stream keeps it and waits at it.
    async fn open_segment(&self, segment: &SegmentRef) -> Result<SegmentEntries, LogReadError> {
        let bad =
            |what: &str| LogReadError::Other(format!("log segment {}: {what}", segment.blob_id));
        if segment.bytes == 0 || segment.bytes > MAX_SEGMENT_BYTES {
            return Err(bad("has an unusable length"));
        }
        if segment.last_seq < segment.first_seq {
            return Err(bad("not a list of entries"));
        }
        let bytes = self
            .fetch_bytes(
                &segment.url,
                &segment.headers,
                &segment.blob_id,
                segment.bytes,
            )
            .await?;
        decode_segment(segment, &bytes).map_err(LogReadError::Other)
    }
}

/// The `log.read` request of one page: the next page of `cursor`, or the first page of
/// `signer` (and `stream`) from `from_seq`.
pub(in crate::log_sync) fn read_request(
    database_id: &str,
    signer: &str,
    stream: Option<&str>,
    from_seq: u64,
    cursor: Option<&str>,
    limit: u32,
) -> LogReadRequest {
    match cursor {
        Some(cursor) => LogReadRequest {
            database_id: database_id.to_owned(),
            cursor: Some(cursor.to_owned()),
            limit: Some(limit),
            ..LogReadRequest::default()
        },
        None => LogReadRequest {
            database_id: database_id.to_owned(),
            signer: Some(signer.to_owned()),
            stream: stream.map(str::to_owned),
            from_seq: Some(from_seq),
            cursor: None,
            limit: Some(limit),
        },
    }
}
