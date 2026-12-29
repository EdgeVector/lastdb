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
    decode_bundle, BundleCursor, DecodedBundle, RegisteredStream, SnapshotCursor, StreamRegistry,
    FIRST_BUNDLE_INDEX,
};
use mutation_log::{DatabaseId, EntryId, NodeKey, StreamId};

use super::metrics::{record, Event};
use super::public::may_read;
use super::{DirectRead, OwnerProgress};
use crate::log_sync::personal::direct_turn::hold_position;
use crate::log_sync::personal::{incoming, Ctx};
use crate::log_sync::relay::RelayClient;

mod ahead;
pub(in crate::log_sync) mod snapshot;

use ahead::Ahead;

/// Where the files of one database are, and the key that opens them.
#[derive(Clone, Copy)]
pub(in crate::log_sync) struct Source<'a> {
    pub read: &'a DirectRead,
    /// The owner prefix under which legacy unprefixed objects live.
    pub locator: &'a str,
    /// Active per-snapshot prefix (`r2-sync/v1/p/<prefix>/...`), when rotated.
    pub prefix: Option<&'a str>,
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
    /// This node may read the database, or every writer has no further file.
    Read,
}

/// How long to wait for a grant ([`Until::Read`]). [`Until::End`] has no limit: a
/// long log takes long, each request has its own limit, and every pass applies a file or ends.
const READ_WAIT: Duration = Duration::from_secs(60);

/// How long one read of a writer goes on before the other writers and the uploads of this
/// device have their turn.
const STRETCH: Duration = Duration::from_secs(5);

/// How a [`catch_up`] ended.
pub(in crate::log_sync) struct CaughtUp {
    /// Files read, and the misses that ended each writer. A file asked for ahead of time and
    /// not there is not counted.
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
    let start = start_of(stream);
    let held = progress.streams.get(&stream.stream).unwrap_or(&start);
    cursor_at(ctx.database, stream, held)
}

/// The next file of `stream` after the position `held`.
fn cursor_at(
    database: DatabaseId,
    stream: &RegisteredStream,
    held: &SnapshotCursor,
) -> Result<BundleCursor, String> {
    let signer = NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?;
    let stream_id = StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?;
    if held.stream != stream.stream {
        return Err("direct R2 saved cursor names the wrong stream".into());
    }
    let previous = match &held.last_entry_id {
        Some(id) => EntryId::from_hex(id).map_err(|_| "bad direct R2 saved predecessor")?,
        None => EntryId::ZERO,
    };
    Ok(BundleCursor {
        database,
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

/// Read and apply the next files of one writer, until its end or for about [`STRETCH`]. The next
/// files are fetched while the ones before them are applied. A blocked file keeps its cursor.
///
/// # Errors
/// Refuses transport and verification failures. The files before the failure stay applied.
pub(in crate::log_sync) async fn read_stream(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    generation: &str,
    progress: &mut OwnerProgress,
    stream: &RegisteredStream,
    journal: Option<&Path>,
) -> Result<StreamRead, String> {
    let started = Instant::now();
    hold_position(ctx, progress, stream, journal).await?;
    let mut at = cursor_of(ctx, progress, stream)?;
    let mut ahead = Ahead::new(*source, generation, at);
    let mut client = None;
    let mut read = 0;
    while started.elapsed() < STRETCH {
        let Some(first) = ahead.next().await? else {
            break;
        };
        let (mut files, mut entries, mut damaged) = (Vec::new(), 0, false);
        let mut next = Some(first);
        while let Some(file) = next {
            record(Event::Found(file.asked));
            let file = match decode_bundle(&file.bytes, at) {
                Ok(file) => file,
                // Apply the files before it. The next read reports this one.
                Err(_) if !files.is_empty() => {
                    damaged = true;
                    break;
                }
                Err(error) => return Err(error),
            };
            at = file.next();
            entries += file.entries.len();
            files.push(file);
            // Small files share one commit.
            next = (entries < relay_protocol::MAX_BATCH)
                .then(|| ahead.arrived())
                .flatten();
        }
        let client = match &client {
            Some(client) => client,
            None => client.insert(RelayClient::for_host(ctx.host, source.attachment_relay)?),
        };
        let ends: Vec<BundleCursor> = files.iter().map(DecodedBundle::next).collect();
        let apply = incoming::direct::apply_direct_files(ctx, client, files);
        let complete = ahead.beside(apply).await?;
        if let Some(end) = complete.checked_sub(1).and_then(|last| ends.get(last)) {
            save_progress(progress, journal, *end)?;
        }
        for _ in 0..complete {
            record(Event::Applied);
        }
        read += complete;
        if complete < ends.len() {
            // The next read of this writer starts at the blocked file, and reports it.
            return Ok(StreamRead::of(read, StreamOutcome::Blocked));
        }
        if damaged {
            break;
        }
    }
    Ok(StreamRead::of(read, StreamOutcome::Idle))
}

/// What one read of a writer did.
pub(in crate::log_sync) struct StreamRead {
    pub state: StreamOutcome,
    /// Files applied.
    pub files: u64,
}

impl StreamRead {
    fn of(files: usize, end: StreamOutcome) -> Self {
        Self {
            state: if files > 0 {
                StreamOutcome::Advanced
            } else {
                end
            },
            files: files as u64,
        }
    }
}

/// Read every other writer in the roster once.
///
/// # Errors
/// Refuses transport and verification failures.
pub(in crate::log_sync) async fn read_pass(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
) -> Result<Vec<(String, StreamRead)>, String> {
    let mut results = Vec::new();
    for stream in &roster.streams {
        if stream.stream == ctx.device_hex {
            continue;
        }
        let read = read_stream(ctx, source, &roster.generation, progress, stream, journal).await?;
        results.push((stream.stream.clone(), read));
    }
    Ok(results)
}

/// Read every writer until `until`. Files of different writers have no common order, so a
/// blocked file is tried again after the others moved.
///
/// # Errors
/// Refuses transport and verification failures.
pub(in crate::log_sync) async fn catch_up(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
    until: Until,
) -> Result<CaughtUp, String> {
    let started = Instant::now();
    let mut blocked = BTreeSet::new();
    let mut requests = 0;
    let mut stalled = false;
    loop {
        if until == Until::Read
            && (started.elapsed() >= READ_WAIT
                || may_read(ctx.host, &ctx.database_id, &ctx.store).await?)
        {
            break;
        }
        let mut advanced = false;
        for (stream, read) in read_pass(ctx, source, roster, progress, journal).await? {
            requests += read.files.max(1);
            match read.state {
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
