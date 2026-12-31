//! The one reader of Direct Sync.
//!
//! A restored device, a member and a public reader read a database the same way: open its
//! snapshot ([`snapshot`]), list its writers, then read the next file of each writer and apply
//! it. A caller chooses where the location and the key come from, and what the node may do
//! after it has read. Neither changes how the database is read.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cloud_log_storage::{
    decode_overlapping_bundle, BundleCursor, DecodedBundle, RegisteredStream, SnapshotCursor,
    StreamRegistry, FIRST_BUNDLE_INDEX,
};
use futures::future::join_all;
use mutation_log::{DatabaseId, EntryId, NodeKey, StreamId};

use super::metrics::{record, Event};
use super::public::may_read;
use super::{DirectRead, OwnerProgress};
use crate::log_sync::personal::direct_turn::hold_position;
use crate::log_sync::personal::{incoming, Ctx};

mod ahead;
mod attachments;
pub(in crate::log_sync) mod history;
pub(in crate::log_sync) mod snapshot;
mod stretch;

use ahead::{Ahead, Place, WRITERS};
use attachments::Attachments;
use stretch::Stretch;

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

/// Apply the next files of one writer, until its end or for one [`Stretch`]. The next files are
/// fetched while the ones before them are applied. A blocked file keeps its cursor.
///
/// # Errors
/// Refuses transport and verification failures. The files before the failure stay applied.
async fn read_stream(
    ctx: &Ctx<'_>,
    attachments: &Attachments<'_>,
    progress: &mut OwnerProgress,
    mut ahead: Ahead<'_>,
    journal: Option<&Path>,
) -> Result<StreamRead, String> {
    let mut stretch = Stretch::new(ctx);
    let mut at = ahead.start();
    let mut read = 0;
    while stretch.goes_on().await {
        let Some(first) = ahead.next().await? else {
            break;
        };
        let (mut files, mut entries, mut damaged) = (Vec::new(), 0, false);
        let mut checked = incoming::Checked::default();
        let mut next = Some(first);
        while let Some(file) = next {
            record(Event::Found(file.asked));
            checked.extend(file.checked);
            let file = match decode_overlapping_bundle(&file.bytes, at) {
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
        let client = attachments.client()?;
        let ends: Vec<BundleCursor> = files.iter().map(DecodedBundle::next).collect();
        let apply = incoming::direct::apply_direct_files(ctx, client, files, checked);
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
    stretch.report(read);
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

/// What one look at the writers of a database did.
pub(in crate::log_sync) struct Pass {
    pub reads: Vec<(String, StreamRead)>,
    /// The log of a writer moved, or no end file says that it is still here. The directory says
    /// where the database is now.
    pub moved: bool,
    /// The first failure. It ended the read of its own writer only.
    pub failed: Option<String>,
}

/// Read every other writer in the roster that is `due` once.
///
/// Most looks find nothing new, so [`WRITERS`] of them are on the way at once. What they find is
/// applied one writer after another.
pub(in crate::log_sync) async fn read_pass(
    ctx: &Ctx<'_>,
    source: &Source<'_>,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    journal: Option<&Path>,
    due: impl Fn(&str) -> bool,
) -> Pass {
    let peers: Vec<&RegisteredStream> = roster
        .streams
        .iter()
        .filter(|row| row.stream != ctx.device_hex && due(&row.stream))
        .collect();
    let mut pass = Pass {
        reads: Vec::new(),
        moved: false,
        failed: None,
    };
    let ctx = &Ctx {
        host: ctx.host,
        target: Arc::clone(&ctx.target),
        log: Some(history::Log {
            source: *source,
            roster,
        }),
    };
    let attachments = Attachments::new(ctx, source.attachment_relay);
    let (mut here, mut unknown) = (false, false);
    for some in peers.chunks(WRITERS) {
        let mut looks = Vec::new();
        for stream in some {
            match next_file(ctx, progress, stream, journal).await {
                Ok(at) => {
                    let ahead = Ahead::new(*source, &attachments, &roster.generation, at);
                    looks.push((stream.stream.clone(), ahead));
                }
                Err(error) => pass.fail(&stream.stream, error),
            }
        }
        let waits = looks.iter_mut().map(|(id, ahead)| {
            let has_end = progress.ends.get(id.as_str()).copied();
            ahead.look(has_end)
        });
        join_all(waits.collect::<Vec<_>>()).await;
        for (id, ahead) in looks {
            match ahead.place() {
                Place::Here => here = true,
                Place::Moved => pass.moved = true,
                Place::Unknown => unknown = true,
                Place::Unused => {}
            }
            if let Some(has_end) = ahead.has_end() {
                progress.ends.insert(id.clone(), has_end);
            } else if ahead.found_more() {
                // Its new file came with an end file.
                progress.ends.remove(&id);
            }
            match read_stream(ctx, &attachments, progress, ahead, journal).await {
                Ok(read) => pass.reads.push((id, read)),
                Err(error) => pass.fail(&id, error),
            }
        }
    }
    // The end files of a database go together when its old log is removed. One that is here
    // answers for the writers that have none yet.
    pass.moved |= unknown && !here;
    pass
}

/// The next file of `stream` to read, from its saved or its applied position.
async fn next_file(
    ctx: &Ctx<'_>,
    progress: &mut OwnerProgress,
    stream: &RegisteredStream,
    journal: Option<&Path>,
) -> Result<BundleCursor, String> {
    hold_position(ctx, progress, stream, journal).await?;
    cursor_of(ctx, progress, stream)
}

impl Pass {
    fn fail(&mut self, stream: &str, error: String) {
        tracing::debug!(target: "lastdbd::log_sync", %stream, %error, "the read of a writer failed; the others go on");
        self.failed.get_or_insert(error);
    }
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
        let pass = read_pass(ctx, source, roster, progress, journal, |_| true).await;
        for (stream, read) in pass.reads {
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
        if let Some(error) = pass.failed {
            // The other writers may have brought the grant. The ordinary turns read this one again.
            if until == Until::Read && may_read(ctx.host, &ctx.database_id, &ctx.store).await? {
                break;
            }
            return Err(error);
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
