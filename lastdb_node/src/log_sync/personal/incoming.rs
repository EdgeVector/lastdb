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
//! A shared database, on an owner device and on a member's replica, runs the
//! same reader over the owner's streams and the streams of every member a grant
//! let propose ([`run_shared`]). Each entry is checked by kind
//! (`verify::check_shared`) and leaves its rows by kind (`incoming_kinds`). An
//! entry that cites one this node does not hold yet stops its stream for the
//! pass, and the streams are listed again, a bounded number of times, so a grant
//! read in one pass names the member streams of the next.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::log_sync::stream_reader::StreamReader;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use mutation_log::{DataBody, EntryHeader, SealOpener, SignedEntry, StreamKind};

use super::body::{self, Change, RecordFile};
use super::database::GrantSource;
use super::verify::{self, Verdict};
use super::{apply, cited, files, incoming_kinds, member_streams, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};
use crate::profile::private_fs as disk;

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

/// The most listings of one shared database turn.
const PASSES: usize = 4;
/// The spool is read this many entries at a time.
const SPOOL_PAGE: u32 = 90;

/// One stream being read.
struct Cursor {
    reader: StreamReader,
    name: String,
    head: Option<ReplayStreamHead>,
    /// The sealed file of the entry being applied, when this device's spool holds it
    /// ([`apply_spooled`]). An entry read from the relay has none: its file is fetched.
    spooled: Option<PathBuf>,
}

/// Apply what the relay holds of the other devices that this node does not.
///
/// With `own`, this device's own stream is read as any other: a store restored from another
/// device's snapshot holds it only through the snapshot's position (`catch_up`).
pub(super) async fn run(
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

/// True when a stream that a turn of this database reads stands below what the relay kept after
/// a snapshot: the read of its next entry answers 410. Nothing is applied. It asks for the
/// stream heads, and for one entry of each stream this store is behind on.
pub(super) async fn reads_behind(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let streams = match ctx.grants {
        GrantSource::StoreRows => member_streams::list(ctx, client).await?.streams,
        GrantSource::OwnerOnly => client.streams(&ctx.database_id, &ctx.node_hex).await?,
    };
    let read: Vec<&RelayStream> = streams
        .iter()
        .filter(|stream| {
            !(stream.is(&ctx.node_hex, &ctx.device_hex)
                || stream.is(&ctx.publisher_hex, &ctx.birth_device_hex)
                || stream.is(&ctx.publisher_hex, &ctx.snapshot_device_hex))
        })
        .collect();
    let names: Vec<String> = read.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (stream, head) in read.iter().zip(heads) {
        if head.as_ref().is_some_and(|held| held.frozen) {
            continue;
        }
        let held = head.map_or(0, |held| held.seq);
        if stream.head_seq <= held {
            continue;
        }
        let next = client
            .read(
                &ctx.database_id,
                &stream.writer,
                Some(&stream.device_id),
                held + 1,
                None,
                1,
            )
            .await;
        match next {
            Err(error) if error.contains(BEHIND_THE_TRIM) => return Ok(true),
            Err(error) => return Err(error),
            Ok(_) => {}
        }
    }
    Ok(false)
}

/// Apply the entries of this device's own stream that its spool holds after the own head row,
/// through `through`, as the entries of any stream are applied: verified against the head
/// row, with the stamp of the entry, and the head row moves with each. A store restored from
/// another device's snapshot holds the spool again and not yet what its entries wrote.
pub(super) async fn apply_spooled(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), String> {
    let mut cursor = Cursor {
        // Nothing is read from the relay: the range is empty.
        reader: StreamReader::new(&ctx.node_hex, &ctx.device_hex, 1, Some(0)),
        name: ctx.own_stream.clone(),
        head: ctx.own_head().await?,
        spooled: None,
    };
    let mut applied = Applied::default();
    loop {
        let after = cursor.head.as_ref().map_or(0, |head| head.seq);
        if after >= through || cursor.head.as_ref().is_some_and(|head| head.frozen) {
            return Ok(());
        }
        let runtime = std::sync::Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, SPOOL_PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            return Err(
                "the spool holds fewer entries of this device than its stream names".into(),
            );
        }
        for item in page.items {
            if item.sequence > through {
                return Ok(());
            }
            let entry: SignedEntry = serde_json::from_slice(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            cursor.spooled = item.file.map(|file| file.path);
            if !apply_entry(ctx, client, &mut cursor, &entry, &mut applied).await? {
                return Err(
                    "an entry this device signed cites an entry the restored store does not hold yet"
                        .into(),
                );
            }
            if cursor.head.as_ref().is_some_and(|head| head.frozen) {
                return Ok(());
            }
        }
    }
}

/// Apply what the relay holds of a shared database: the owner's streams, then the
/// streams of every member a grant let propose. Also returns the last listing.
pub(super) async fn run_shared(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    own: bool,
) -> Result<(Applied, Vec<RelayStream>), String> {
    let mut total = Applied::default();
    let mut writers = None;
    let mut streams = Vec::new();
    for _ in 0..PASSES {
        let listed = member_streams::list(ctx, client).await?;
        let pass = Box::pin(run(ctx, client, &listed.streams, own)).await?;
        streams = listed.streams;
        total.entries += pass.entries;
        total.through = total.through.max(pass.through);
        total.tip = total.tip.max(pass.tip);
        total.streams = pass.streams;
        let unchanged = writers.replace(listed.writers) == Some(listed.writers);
        // Another pass helps only when an entry waited, or a grant named a new member.
        if !pass.waited && (unchanged || pass.entries == 0) {
            break;
        }
    }
    Ok((total, streams))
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
        if !apply_entry(ctx, client, &mut cursors[index], &entry, applied).await? {
            cursors[index].reader.stop();
            applied.waited = true;
        }
    }
    Ok(())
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
    let (verdict, cites) = match ctx.grants {
        GrantSource::StoreRows => {
            let cites = cited::load(ctx, &entry.header().seen_heads).await?;
            let verdict = verify::check_shared(ctx, writer, device, head, entry, &cites)?;
            (verdict, cites)
        }
        GrantSource::OwnerOnly => {
            let verdict = verify::check(ctx, writer, device, head, entry)?;
            (verdict, HashMap::new())
        }
    };
    let hash = match verdict {
        Verdict::Next { hash } => hash,
        Verdict::Refused(reason) => return freeze(ctx, cursor, &reason).await.map(|()| true),
        Verdict::Wait => return Ok(false),
    };
    let header = entry.header();
    let next = apply::head_of(header, &hash);
    let rows = match ctx.grants {
        GrantSource::StoreRows => incoming_kinds::rows(ctx, entry, &hash, &cites)?,
        GrantSource::OwnerOnly => Vec::new(),
    };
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
