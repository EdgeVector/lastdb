//! The one reader of Direct Sync.
//!
//! A restored device, a member and a public reader read a database the same way: open its
//! snapshot ([`snapshot`]), list its writers, then read the next file of each writer and apply
//! it. A caller chooses where the location and the key come from, and what the node may do
//! after it has read. Neither changes how the database is read.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use cloud_log_storage::{
    BundleCursor, BundleKind, RegisteredStream, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use mutation_log::{EntryId, NodeKey, StreamId};

use super::metrics::{record, Event};
use super::public::require_public_read;
use super::{DirectRead, OwnerProgress};
use crate::log_sync::personal::{incoming, Ctx};
use crate::log_sync::relay::RelayClient;

pub(in crate::log_sync) mod snapshot;

/// Where the files of one database are, and the key that opens them.
#[derive(Clone, Copy)]
pub(in crate::log_sync) struct Source<'a> {
    pub read: &'a DirectRead,
    /// The owner prefix under which the objects live.
    pub locator: &'a str,
    pub key: &'a [u8; 32],
    /// The relay that serves attachments.
    pub attachment_relay: &'a str,
}

/// Only a genuine miss or an empty local spool is idle. A verified file can
/// be present but blocked by a dependency or a paused native replay head.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::log_sync) enum StreamOutcome {
    Idle,
    Advanced,
    Blocked,
}

/// When [`catch_up`] may stop.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::log_sync) enum Until {
    /// Every writer has no further file.
    End,
    /// The database grants public read, or every writer has no further file.
    PublicRead,
}

impl Until {
    const fn limit(self) -> Duration {
        match self {
            Self::End => Duration::from_secs(600),
            Self::PublicRead => Duration::from_secs(60),
        }
    }
}

/// How a [`catch_up`] ended.
pub(in crate::log_sync) struct CaughtUp {
    pub requests: u64,
    /// A file is present that depends on something this node does not hold.
    pub blocked: bool,
}

/// The next file of `stream` that this node reads.
pub(in crate::log_sync) fn cursor_of(
    ctx: &Ctx<'_>,
    progress: &OwnerProgress,
    stream: &RegisteredStream,
) -> Result<BundleCursor, String> {
    let signer = NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?;
    let stream_id = StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?;
    let start = start_of(stream);
    let held = progress.streams.get(&stream.stream).unwrap_or(&start);
    if held.stream != stream.stream {
        return Err("direct R2 saved cursor names the wrong stream".into());
    }
    let previous = match &held.last_entry_id {
        Some(id) => EntryId::from_hex(id).map_err(|_| "bad direct R2 saved predecessor")?,
        None => EntryId::ZERO,
    };
    Ok(BundleCursor {
        database: ctx.database,
        signer,
        stream: stream_id,
        next_bundle_index: held.next_bundle_index,
        next_mutation_seq: held.next_mutation_seq,
        previous,
    })
}

/// The position before the first file of a registered stream.
fn start_of(stream: &RegisteredStream) -> SnapshotCursor {
    SnapshotCursor {
        stream: stream.stream.clone(),
        next_bundle_index: FIRST_BUNDLE_INDEX,
        next_mutation_seq: stream.first_mutation_seq,
        last_entry_id: None,
    }
}

/// Move one stream to `next`, in the journal first when there is one.
pub(in crate::log_sync) fn save_progress(
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
    next: BundleCursor,
) -> Result<(), String> {
    let mut updated = progress.clone();
    let stream = next.stream.to_hex();
    updated.streams.insert(
        stream.clone(),
        SnapshotCursor {
            stream,
            next_bundle_index: next.next_bundle_index,
            next_mutation_seq: next.next_mutation_seq,
            last_entry_id: Some(next.previous.to_hex()),
        },
    );
    if let Some(path) = journal {
        updated.persist(path)?;
    }
    *progress = updated;
    Ok(())
}

/// Read and apply the next file of one writer. A blocked file keeps its cursor.
///
/// # Errors
/// Refuses transport and verification failures.
pub(in crate::log_sync) async fn read_stream(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    generation: &str,
    progress: &mut OwnerProgress,
    stream: &RegisteredStream,
    journal: Option<&Path>,
) -> Result<StreamOutcome, String> {
    let cursor = cursor_of(ctx, progress, stream)?;
    let file = if stream.stream_kind == BundleKind::Proposal {
        source
            .read
            .poll_proposal(source.locator, generation, source.key, cursor)
            .await?
    } else {
        source
            .read
            .poll_bundle(source.locator, generation, source.key, cursor)
            .await?
    };
    let Some(file) = file else {
        return Ok(StreamOutcome::Idle);
    };
    let client = RelayClient::for_host(ctx.host, source.attachment_relay)?;
    let Some(next) = incoming::direct::apply_direct_bundle(ctx, &client, &file).await? else {
        return Ok(StreamOutcome::Blocked);
    };
    save_progress(progress, journal, next)?;
    record(Event::Applied);
    Ok(StreamOutcome::Advanced)
}

/// Read at most one file of every other writer in the roster.
///
/// # Errors
/// Refuses transport and verification failures.
pub(in crate::log_sync) async fn read_pass(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
) -> Result<Vec<(String, StreamOutcome)>, String> {
    let mut results = Vec::new();
    for stream in &roster.streams {
        if stream.stream == ctx.device_hex {
            continue;
        }
        let state = read_stream(ctx, source, &roster.generation, progress, stream, journal).await?;
        results.push((stream.stream.clone(), state));
    }
    Ok(results)
}

/// Read every writer until `until`. Files of different writers have no common order, so a
/// blocked file is tried again after the others moved.
///
/// # Errors
/// Refuses transport and verification failures, and a tail that does not end in time.
pub(in crate::log_sync) async fn catch_up(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
    until: Until,
) -> Result<CaughtUp, String> {
    let deadline = Instant::now() + until.limit();
    let mut blocked = BTreeSet::new();
    let mut requests = 0;
    let mut stalled = false;
    loop {
        let reached = until == Until::PublicRead && require_public_read(&ctx.store).await.is_ok();
        let late = Instant::now() >= deadline;
        if late && until == Until::End {
            return Err("direct R2 did not reach the end of every writer in time".into());
        }
        if reached || late {
            break;
        }
        let mut advanced = false;
        for (stream, state) in read_pass(ctx, source, roster, progress, journal).await? {
            requests += 1;
            match state {
                StreamOutcome::Idle if blocked.contains(&stream) => {
                    return Err("a blocked direct R2 file disappeared".into());
                }
                StreamOutcome::Idle => {}
                StreamOutcome::Advanced => {
                    blocked.remove(&stream);
                    advanced = true;
                }
                StreamOutcome::Blocked => {
                    blocked.insert(stream);
                }
            }
        }
        if !advanced && (blocked.is_empty() || stalled) {
            break;
        }
        stalled = !advanced;
    }
    Ok(CaughtUp {
        requests,
        blocked: !blocked.is_empty(),
    })
}
