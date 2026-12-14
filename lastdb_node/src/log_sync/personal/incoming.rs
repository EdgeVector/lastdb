//! Read the other devices' streams from the relay and apply them.
//!
//! Each turn the node asks the relay for the heads of the owner's device
//! streams, which is one call and no entries. A stream whose relay head is above
//! the head row of this node is read from the entry after that row. The streams
//! are merged by order value (then node key, device id and sequence number), one
//! page of each at a time, so memory does not depend on how many entries there
//! are, and a schema change arrives before the records that use it.
//!
//! Every entry is verified (signature, chain to the head row, order rule), opened
//! and applied by [`apply::remote`], which writes the record, its winner row and
//! the head row of the stream in one store transaction. After a restart nothing
//! is replayed: the head rows say where each stream stands. A file that a record
//! names is fetched and checked before the record commits.
//!
//! Every database, on an owner device and on a member's replica, runs the same
//! reader over the owner's streams and the streams of every member a grant let
//! propose ([`receive`]). A database with no grants has no such member, so the
//! reader lists and reads its owner's streams only. Each entry is checked by kind
//! (`verify::check`) and leaves its rows by kind (`incoming_kinds`). An entry that
//! cites one this node does not hold yet stops its stream for the pass, and the
//! streams are listed again, a bounded number of times, so a grant read in one
//! pass names the member streams of the next.

use std::path::PathBuf;

use crate::log_sync::stream_reader::StreamReader;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use mutation_log::{DataBody, EntryHeader, NodeKey, SealOpener, SignedEntry, StreamKind};

use super::body::{self, Change};
use super::verify::{self, Verdict};
use super::{apply, cited, incoming_kinds, member_streams, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::profile::private_fs as disk;

mod file;
mod merge;
mod own;
use file::invalid_file_reason;
pub(super) use own::{apply_spooled, reads_behind};

/// What one run applied.
#[derive(Default)]
pub(super) struct Applied {
    /// Entries applied.
    pub(super) entries: u64,
    /// The highest sequence number among them.
    pub(super) through: u64,
    /// Highest applied sequence number across non-frozen remote streams.
    pub(super) tip: u64,
    /// Device streams of other devices that the relay lists.
    pub(super) streams: usize,
    /// True when a stream stopped at an entry that cites one not held yet.
    waited: bool,
    /// True when an owner stream paused earlier in this pass (`Wait` or `MissingBlob`).
    paused_earlier: bool,
}

/// The most listings of one turn.
const PASSES: usize = 4;

/// One stream being read.
struct Cursor {
    reader: StreamReader,
    name: String,
    head: Option<ReplayStreamHead>,
    /// The sealed file of the entry being applied, when this device's spool holds it
    /// ([`apply_spooled`]). An entry read from the relay has none: its file is fetched.
    spooled: Option<PathBuf>,
}

/// Apply what the listed `streams` hold that this node does not: one pass of [`receive`].
///
/// With `own`, this device's own stream is read as any other: a store restored from another
/// device's snapshot holds it only through the snapshot's position (`catch_up`).
async fn run(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    own: bool,
) -> Result<Applied, String> {
    file::clear_orphaned_incoming(ctx);
    // This device's own entries are in its store already, with their rows: a
    // member's proposal leaves its cited stub in the commit that signs it.
    let others: Vec<&RelayStream> = streams
        .iter()
        .filter(|stream| {
            let skipped = (!own && stream.is(&ctx.node_hex, &ctx.device_hex))
                || stream.is(&ctx.publisher_hex, &ctx.birth_device_hex)
                || stream.is(&ctx.publisher_hex, &ctx.snapshot_device_hex);
            !skipped
        })
        .collect();
    let names: Vec<String> = others.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let mut applied = Applied {
        streams: others.len(),
        ..Applied::default()
    };
    let mut cursors = Vec::new();
    for ((stream, name), head) in others.iter().zip(names).zip(heads) {
        if let Some(held) = &head {
            if held.frozen {
                continue;
            }
            if held.seq == stream.head_seq && held.hash != stream.head_hash {
                return Err(format!(
                    "the relay's entry {} of a stream differs from the applied one",
                    held.seq
                ));
            }
            applied.tip = applied.tip.max(held.seq);
        }
        let held = head.as_ref().map_or(0, |held| held.seq);
        if stream.head_seq > held {
            cursors.push(Cursor {
                reader: StreamReader::new(
                    &stream.writer,
                    &stream.device_id,
                    held + 1,
                    Some(stream.head_seq),
                ),
                name,
                head,
                spooled: None,
            });
        }
    }
    merge::apply(ctx, client, &mut cursors, &mut applied).await?;
    Ok(applied)
}

type ReceiveResult = Result<(Vec<RelayStream>, Result<Applied, String>), String>;

/// Apply what the relay holds of a database: the owner's streams, and the streams of every
/// member a grant let propose. Returns the last listing with what the read applied or why it
/// stopped, so a caller can send on that listing after a failed read. `Err` when the relay
/// gave no listing at all.
#[inline(never)]
pub(super) fn receive<'a>(
    ctx: &'a Ctx<'_>,
    client: &'a RelayClient,
    own: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ReceiveResult> + Send + 'a>> {
    Box::pin(receive_inner(ctx, client, own))
}

async fn receive_inner(ctx: &Ctx<'_>, client: &RelayClient, own: bool) -> ReceiveResult {
    let mut total = Applied::default();
    let mut streams: Option<Vec<RelayStream>> = None;
    for _ in 0..PASSES {
        let listed = match member_streams::list(ctx, client).await {
            Ok(listed) => listed,
            Err(error) => {
                return match streams {
                    Some(streams) => Ok((streams, Err(error))),
                    None => Err(error),
                }
            }
        };
        let pass = match Box::pin(run(ctx, client, &listed.streams, own)).await {
            Ok(pass) => pass,
            Err(error) => return Ok((listed.streams, Err(error))),
        };
        streams = Some(listed.streams);
        total.entries += pass.entries;
        total.through = total.through.max(pass.through);
        total.tip = total.tip.max(pass.tip);
        total.streams = pass.streams;
        // Another pass helps only when this pass made progress (applied an entry or learned a
        // new member from a grant) and either an entry waited or new members need listing.
        let new_members = member_streams::members(ctx).await? != listed.members;
        if !new_members && (!pass.waited || pass.entries == 0) {
            break;
        }
    }
    Ok((streams.unwrap_or_default(), Ok(total)))
}

/// Outcome of opening and applying a direct data entry.
enum DataStep {
    Applied,
    /// The stream was frozen.
    Stopped,
    /// The stream was deferred until the next turn (e.g. `MissingBlob`).
    Deferred,
    /// The entry waits on state not held yet (such as an owner schema); stop this
    /// cursor and allow another listing pass in this turn.
    Wait,
}

/// Verify and apply one entry. `false` when it waits for an entry or schema not held yet.
async fn apply_entry(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    entry: &SignedEntry,
    applied: &mut Applied,
) -> Result<bool, String> {
    let head = cursor.head.as_ref().map(super::chain_head).transpose()?;
    let (writer, device) = (&cursor.reader.writer, &cursor.reader.device);
    let cites = cited::load(ctx, &entry.header().seen_heads).await?;
    let hash = match verify::check(ctx, writer, device, head, entry, &cites)? {
        Verdict::Next { hash } => hash,
        Verdict::Refused(reason) => return freeze(ctx, cursor, &reason).await.map(|()| true),
        Verdict::Wait => return Ok(false),
    };
    let header = entry.header();
    let next = apply::head_of(header, &hash);
    let rows = incoming_kinds::rows(ctx, entry, &hash, &cites)?;
    match entry {
        SignedEntry::Data { body: data, .. } if data.stream == StreamKind::Direct => {
            // An owner write that accepts a proposal names it by its entry id and cites it:
            // the cited proposal names its signer.
            let proposer = data
                .incorporated_from
                .and_then(|proposal| cites.get(&proposal))
                .filter(|meta| meta.proposal)
                .map(|meta| meta.position.node_key);
            match apply_data(
                ctx,
                client,
                cursor,
                (header, data, proposer),
                &next,
                (&rows, applied.paused_earlier),
            )
            .await?
            {
                DataStep::Applied => {}
                DataStep::Stopped => return Ok(true),
                DataStep::Deferred => {
                    if cursor.reader.writer == ctx.publisher_hex {
                        applied.paused_earlier = true;
                    }
                    return Ok(true);
                }
                DataStep::Wait => return Ok(false),
            }
        }
        _ => apply::at_head(ctx, &cursor.name, &next, header, &rows).await?,
    }
    applied.entries += 1;
    applied.through = applied.through.max(header.writer_seq);
    applied.tip = applied.tip.max(header.writer_seq);
    cursor.head = Some(next);
    Ok(true)
}

/// Open, parse, and validate a direct data entry's sealed payload. Returns `None` if the stream
/// was frozen for an invalid payload.
async fn open_direct_change(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    header: &EntryHeader,
    data: &DataBody,
    proposer: Option<NodeKey>,
) -> Result<Option<Change>, String> {
    let Some(plain) = ctx.sealer.open(header, &data.payload) else {
        freeze(ctx, cursor, "a payload does not open").await?;
        return Ok(None);
    };
    let Ok(accepted) = body::parse(&plain) else {
        freeze(ctx, cursor, "a payload is not an accepted write").await?;
        return Ok(None);
    };
    let Ok(mut change) = body::classify(&accepted) else {
        freeze(ctx, cursor, "a payload is not a valid change").await?;
        return Ok(None);
    };
    if header.node_key != ctx.owner_key() && !matches!(&change, Change::Record(_)) {
        freeze(ctx, cursor, "a member may publish only record changes").await?;
        return Ok(None);
    }
    if let Some(reason) = invalid_file_reason(data, &change) {
        freeze(ctx, cursor, reason).await?;
        return Ok(None);
    }
    // An owner write that accepts a proposal names the proposer as the writer of
    // the record, as it does in the store of the owner device that signed it.
    if let Change::Record(record) = &mut change {
        if header.node_key != ctx.owner_key() {
            record.mutation.writer = Some(header.node_key.to_hex());
        } else if let Some(proposer) = proposer {
            record.mutation.writer = Some(proposer.to_hex());
        }
    }
    Ok(Some(change))
}

/// Open and apply a direct data entry.
async fn apply_data(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    (header, data, proposer): (&EntryHeader, &DataBody, Option<NodeKey>),
    next: &ReplayStreamHead,
    (rows, earlier_paused): (&[LogRow], bool),
) -> Result<DataStep, String> {
    let Some(change) = open_direct_change(ctx, cursor, header, data, proposer).await? else {
        return Ok(DataStep::Stopped);
    };
    match file::pre_fetch(ctx, header, &change, earlier_paused).await? {
        file::PreFetch::Proceed => {}
        file::PreFetch::Skip => {
            apply::at_head(ctx, &cursor.name, next, header, rows).await?;
            return Ok(DataStep::Applied);
        }
        file::PreFetch::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring stream whose schema is not yet present locally"
            );
            return Ok(DataStep::Wait);
        }
    }
    let blob = match file::fetch(ctx, client, cursor, header, data, &change).await? {
        file::FetchedFile::Ready(blob) => blob,
        file::FetchedFile::InvalidEntry(reason) => {
            return freeze(ctx, cursor, reason)
                .await
                .map(|()| DataStep::Stopped);
        }
        file::FetchedFile::MissingBlob => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring member stream whose record file is not yet available on the relay"
            );
            cursor.reader.stop();
            return Ok(DataStep::Deferred);
        }
    };
    let outcome = apply::remote(
        ctx,
        apply::RemoteEntry {
            client,
            stream: &cursor.name,
            next,
            header,
            change,
            blob: blob.as_deref(),
            rows,
            earlier_paused,
        },
    )
    .await;
    if let Some(path) = &blob {
        let _ = disk::remove_private(path);
    }
    match outcome? {
        apply::ApplyOutcome::Applied => Ok(DataStep::Applied),
        apply::ApplyOutcome::InvalidEntry(reason) => freeze(ctx, cursor, reason)
            .await
            .map(|()| DataStep::Stopped),
        apply::ApplyOutcome::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring stream whose schema is not yet present locally"
            );
            Ok(DataStep::Wait)
        }
    }
}

/// Mark a stream that carried an entry that is not valid. It is never read again.
async fn freeze(ctx: &Ctx<'_>, cursor: &mut Cursor, reason: &str) -> Result<(), String> {
    tracing::warn!(
        target: "lastdbd::log_sync",
        stream = %cursor.name,
        reason,
        "a device stream carried an invalid entry and is frozen"
    );
    let frozen = ReplayStreamHead {
        frozen: true,
        ..cursor.head.clone().unwrap_or(ReplayStreamHead {
            seq: 0,
            hash: mutation_log::Hex32::ZERO.to_hex(),
            order: 0,
            frozen: false,
        })
    };
    ctx.store
        .mutation_manager()
        .set_replay_stream_head(&cursor.name, &frozen)
        .await
        .map_err(|error| format!("a frozen stream could not be recorded: {error}"))?;
    cursor.head = Some(frozen);
    cursor.reader.stop();
    Ok(())
}
