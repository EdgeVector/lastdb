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

use std::path::{Path, PathBuf};

use crate::log_sync::stream_reader::StreamReader;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use mutation_log::{DataBody, EntryHeader, SealOpener, SignedEntry, StreamKind};

use super::body::{self, Change, RecordFile};
use super::verify::{self, Verdict};
use super::{apply, cited, files, incoming_kinds, member_streams, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::profile::private_fs as disk;

mod own;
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
    clear_orphaned_incoming(ctx);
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
    merge(ctx, client, &mut cursors, &mut applied).await?;
    Ok(applied)
}

/// Apply what the relay holds of a database: the owner's streams, and the streams of every
/// member a grant let propose. Returns the last listing with what the read applied or why it
/// stopped, so a caller can send on that listing after a failed read. `Err` when the relay
/// gave no listing at all.
pub(super) async fn receive(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    own: bool,
) -> Result<(Vec<RelayStream>, Result<Applied, String>), String> {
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
        // Another pass helps only when an entry waited, or a grant that this pass applied
        // named a member whose streams were not listed.
        if !pass.waited && member_streams::members(ctx).await? == listed.members {
            break;
        }
    }
    Ok((streams.unwrap_or_default(), Ok(total)))
}

/// Apply the entries of the cursors in merge order.
async fn merge(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursors: &mut [Cursor],
    applied: &mut Applied,
) -> Result<(), String> {
    while let Some((index, entry)) =
        crate::log_sync::stream_reader::next_ordered(&ctx.database_id, client, cursors, |cursor| {
            &mut cursor.reader
        })
        .await?
    {
        if cursors.len() == 1 && batchable(&entry) {
            let mut entries = vec![entry];
            while entries.len() < 90 && cursors[index].reader.front_entry().is_some_and(batchable) {
                entries.push(cursors[index].reader.pop().expect("checked front entry"));
            }
            if entries.len() > 1 && apply_batch(ctx, &mut cursors[index], &entries, applied).await?
            {
                continue;
            }
            for entry in entries {
                if !apply_entry(ctx, client, &mut cursors[index], &entry, applied).await? {
                    cursors[index].reader.stop();
                    applied.waited = true;
                    break;
                }
            }
            continue;
        }
        if !apply_entry(ctx, client, &mut cursors[index], &entry, applied).await? {
            cursors[index].reader.stop();
            applied.waited = true;
        }
    }
    Ok(())
}

/// The scale catch-up path is one owner stream of ordinary direct writes.  A
/// batch never crosses streams, citations, files, or incorporated proposals.
fn batchable(entry: &SignedEntry) -> bool {
    matches!(entry, SignedEntry::Data { body, .. }
        if body.stream == StreamKind::Direct
            && body.file.is_none()
            && body.incorporated_from.is_none()
            && entry.header().seen_heads.is_empty())
}

/// Verify and stage one contiguous page together.  Returning false leaves the
/// first entry to the normal path, which retains precise freeze/wait handling.
async fn apply_batch(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    entries: &[SignedEntry],
    applied: &mut Applied,
) -> Result<bool, String> {
    let mut head = cursor.head.clone();
    let first_seq = entries[0].header().writer_seq;
    let mut records = Vec::with_capacity(entries.len());
    let mut last = None;
    for entry in &entries {
        let cites = cited::load(ctx, &entry.header().seen_heads).await?;
        let checked = verify::check(
            ctx,
            &cursor.reader.writer,
            &cursor.reader.device,
            head.as_ref().map(super::chain_head).transpose()?,
            entry,
            &cites,
        )?;
        let Verdict::Next { hash } = checked else {
            return Ok(false);
        };
        let SignedEntry::Data { body: data, .. } = entry else {
            return Ok(false);
        };
        let Some(plain) = ctx.sealer.open(entry.header(), &data.payload) else {
            return Ok(false);
        };
        let Ok(accepted) = body::parse(&plain) else {
            return Ok(false);
        };
        let Ok(change) = body::classify(&accepted) else {
            return Ok(false);
        };
        if invalid_file_reason(data, &change).is_some() {
            return Ok(false);
        }
        let Change::Record(record) = change else {
            return Ok(false);
        };
        let next = apply::head_of(entry.header(), &hash);
        head = Some(next.clone());
        records.push(apply::ReplayRecord {
            stamp: apply::stamp_of(entry.header()),
            mutation: record.mutation,
        });
        last = Some((next, entry.header().writer_seq));
    }
    let Some((next, through)) = last else {
        return Ok(false);
    };
    apply::records_at_head(ctx, &cursor.name, first_seq, &next, records).await?;
    applied.entries += entries.len() as u64;
    applied.through = applied.through.max(through);
    applied.tip = applied.tip.max(through);
    cursor.head = Some(next);
    Ok(true)
}

/// Verify and apply one entry. `false` when it waits for an entry it cites.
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
            if !apply_data(ctx, client, cursor, (header, data), &next, &rows).await? {
                return Ok(true);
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

/// Open and apply a direct data entry. `false` when it froze the stream.
async fn apply_data(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    (header, data): (&EntryHeader, &DataBody),
    next: &ReplayStreamHead,
    rows: &[LogRow],
) -> Result<bool, String> {
    let Some(plain) = ctx.sealer.open(header, &data.payload) else {
        return freeze(ctx, cursor, "a payload does not open")
            .await
            .map(|()| false);
    };
    let Ok(accepted) = body::parse(&plain) else {
        return freeze(ctx, cursor, "a payload is not an accepted write")
            .await
            .map(|()| false);
    };
    let Ok(mut change) = body::classify(&accepted) else {
        return freeze(ctx, cursor, "a payload is not a valid change")
            .await
            .map(|()| false);
    };
    if let Some(reason) = invalid_file_reason(data, &change) {
        return freeze(ctx, cursor, reason).await.map(|()| false);
    }
    // An owner write that accepts a proposal names the proposer as the writer of
    // the record, as it does in the store of the owner device that signed it.
    if let (Some(from), Change::Record(record)) = (&data.incorporated_from, &mut change) {
        record.mutation.writer = Some(from.node_key.to_hex());
    }
    if apply::superseded(ctx, header, &change).await? {
        apply::at_head(ctx, &cursor.name, next, header, rows).await?;
        return Ok(true);
    }
    let blob = fetch_file(ctx, client, data, &change, cursor.spooled.as_deref()).await?;
    let outcome = apply::remote(
        ctx,
        &cursor.name,
        next,
        header,
        change,
        blob.as_deref(),
        rows,
    )
    .await;
    if let Some(path) = &blob {
        let _ = disk::remove_private(path);
    }
    if let apply::ApplyOutcome::InvalidEntry(reason) = outcome? {
        return freeze(ctx, cursor, reason).await.map(|()| false);
    }
    Ok(true)
}

/// Remove any temporary or leftover incoming blob files from an interrupted turn.
fn clear_orphaned_incoming(ctx: &Ctx<'_>) {
    let dir = ctx
        .host
        .home
        .join("log-sync")
        .join(&ctx.database_id)
        .join("incoming");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|kind| kind.is_file()) {
            let _ = disk::remove_private(&entry.path());
        }
    }
}

fn invalid_file_reason(data: &DataBody, change: &Change) -> Option<&'static str> {
    let Change::Record(record) = change else {
        return None;
    };
    let RecordFile::Put(marker) = &record.file else {
        return None;
    };
    if data.file.is_none() {
        return Some("a record sets a file that its entry does not name");
    }
    if marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
        return Some("a record file exceeds the 32 MiB store value limit");
    }
    None
}

/// Fetch the sealed blob of the file a record write sets, into a file.
async fn fetch_file(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    data: &DataBody,
    change: &Change,
    spooled: Option<&Path>,
) -> Result<Option<PathBuf>, String> {
    let Change::Record(record) = change else {
        return Ok(None);
    };
    let RecordFile::Put(marker) = &record.file else {
        return Ok(None);
    };
    let file = data
        .file
        .as_ref()
        .ok_or("a record sets a file that its entry does not name")?;
    let sha256 = file.sha256.to_hex();
    let dest = ctx
        .host
        .home
        .join("log-sync")
        .join(&ctx.database_id)
        .join("incoming")
        .join(&sha256);
    if let Some(held) = spooled {
        // The spool keeps its file for the sender. The apply takes a copy, which it removes.
        let sealed = std::fs::read(held)
            .map_err(|error| format!("cannot read the file of a spool entry: {error}"))?;
        disk::write_private(&dest, &sealed)
            .map_err(|error| format!("cannot copy the file of a spool entry: {error}"))?;
        return Ok(Some(dest));
    }
    client
        .blob_get(
            &ctx.database_id,
            &sha256,
            marker.size_bytes + files::ENVELOPE_OVERHEAD,
            &dest,
        )
        .await?;
    Ok(Some(dest))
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
