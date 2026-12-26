//! The verified index moves with the file store during catch-up and rollback.
use super::attachment_index::{self as index, Position, Row};
use super::{attachment_cache, Ctx};
use crate::profile::private_fs as disk;
use fold_db::crypto::unified::open;
use fold_db::storage::disk_pack::snapshot::LiveFileRef;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;
const INVALID: &str = "cannot verify the restored attachment index";
pub(super) struct Cut {
    pub(super) linked: bool,
    pub(super) live: Option<Vec<LiveFileRef>>,
}

fn file(data: &Path) -> PathBuf {
    data.join(disk_format::layout::CAS_DIR)
        .join("attachment-index-v2")
}

/// A restore or an applied entry can leave a file entirely on the relay.
/// A later settings change must never make an empty native store authoritative.
pub(super) fn require_support(ctx: &Ctx<'_>, named: bool) -> Result<(), String> {
    if named {
        return Ok(());
    }
    let home = &ctx.host.home;
    let db = &ctx.database_id;
    let data = crate::host::owned::Tables::data_dir(home, db);
    let path = data.join(disk_format::layout::HOME_FORMAT_FILE);
    let bytes = disk::read_file_limited(&path, disk_format::versions::HOME_MARKER_MAX_BYTES, false)
        .map_err(|_| INVALID)?
        .ok_or(INVALID)?;
    let marker = disk_format::versions::read_home_marker(&bytes).ok_or(INVALID)?;
    if marker.min_reader >= disk_format::versions::DEFERRED_FILE_MIN_READER {
        return Err(
            "the configured relay does not support this home's attachment references".into(),
        );
    }
    Ok(())
}

pub(super) fn protect(data: &Path) -> Result<(), String> {
    fold_db::storage::disk_pack::require_deferred_file_reader(data)
        .map_err(|e| format!("cannot protect attachment references: {e}"))
}

pub(super) fn protect_missing(ctx: &Ctx<'_>) -> Result<(), String> {
    let data = crate::host::owned::Tables::data_dir(&ctx.host.home, &ctx.database_id);
    fold_db::storage::disk_pack::require_missing_file_reader(&data).map_err(|e| e.to_string())
}

pub(super) fn install(data: &Path, bytes: &[u8]) -> Result<(), String> {
    protect(data)?;
    disk::write_private(&file(data), bytes).map_err(|_| INVALID.to_owned())
}

fn restored(home: &Path, db: &str, key: &[u8; 32]) -> Result<BTreeMap<String, Row>, String> {
    if !relay_protocol::is_hex64(db) {
        return Err(INVALID.into());
    }
    let data = crate::host::owned::Tables::data_dir(home, db);
    restored_at(&data, db, key)
}

pub(super) fn restored_at(
    data: &Path,
    db: &str,
    key: &[u8; 32],
) -> Result<BTreeMap<String, Row>, String> {
    let Some(bytes) = disk::read_limited(&file(data), relay_protocol::MANIFEST_LIMIT as usize)
        .map_err(|_| INVALID)?
    else {
        return Ok(BTreeMap::new());
    };
    let plain = Zeroizing::new(open(key, &index::binding(db), &bytes).map_err(|_| INVALID)?);
    let rows: Vec<Row> = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    Ok(rows.into_iter().map(|r| (r.path.clone(), r)).collect())
}

pub(super) fn legacy(row: &Row) -> bool {
    row.source.file_name.is_none()
        && row.content_sha256.is_none()
        && relay_protocol::is_hex64(&row.sealed_sha256)
}

fn matches(row: &Row, position: Option<&Position>) -> bool {
    // Callers have already matched the exact versioned record path. Older
    // snapshots reused one upload for identical encrypted rows. Its position
    // identifies the bytes to open, not necessarily this record's own write.
    // The authenticated native checksum and live file marker still apply.
    if legacy(row) {
        return true;
    }
    row.source
        .position
        .as_ref()
        .is_none_or(|p| position.is_none_or(|v| p == v))
}

/// Drop resident `:cNNNN` inventory rows once their base live path is matched.
/// Chunk CAS rows are not independent LiveFileRef entries.
fn drain_chunk_rows(native: &mut BTreeMap<String, Row>, base: &str) {
    let prefix = format!("{base}:c");
    native.retain(|path, _| !path.starts_with(&prefix));
}

/// Single-blob uploads seal the whole plaintext; chunked transfers name only
/// the sealed manifest (or one chunk envelope) as `source.bytes`.
fn attachment_source_bytes_ok(marker: &fold_db::record_value::FileMarker, row: &Row) -> bool {
    let envelope = disk_format::versions::ENVELOPE_OVERHEAD;
    if marker
        .size_bytes
        .checked_add(envelope)
        .is_some_and(|n| n == row.source.bytes)
    {
        return true;
    }
    // Chunked: content digest must match, and source bytes are a sealed transfer.
    row.content_sha256.as_ref() == Some(&marker.sha256)
        && marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES
        && (envelope..=super::attachment_index::MAX_BYTES).contains(&row.source.bytes)
}

fn signed(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    path: &str,
    position: Option<&Position>,
) -> Result<Option<Row>, String> {
    // Recovery can move a snapshot file to a fresh local record version.
    // Keep its original source, including the original encryption binding.
    let position = position.filter(|p| p.seq != 0);
    if let Some(row) = attachment_cache::recovered(home, db, key, path, position)? {
        return Ok(Some(row));
    }
    let Some(pos) = position else { return Ok(None) };
    Ok(
        attachment_cache::by_position(home, db, key, pos)?.map(|(digest, source)| Row {
            path: path.into(),
            sealed_sha256: String::new(),
            content_sha256: Some(digest),
            source,
        }),
    )
}

pub(super) fn lookup(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    path: &str,
    position: Option<&Position>,
    repaired: bool,
) -> Result<Option<Row>, String> {
    if repaired {
        // An older installed index can still point to the pre-repair
        // native seed at this same path. A verified signed repair wins.
        if let Some(row) = signed(home, db, key, path, position)? {
            return Ok(Some(row));
        }
    }
    if let Some(row) = restored(home, db, key)?
        .remove(path)
        .filter(|row| matches(row, position))
    {
        return Ok(Some(row));
    }
    if repaired {
        return Ok(None);
    }
    signed(home, db, key, path, position)
}

/// Match each pinned record to the current signed index, installed index or
/// signed write. A link never needs an owned local copy to survive a cut.
pub(super) async fn complete(
    ctx: &Ctx<'_>,
    client: &crate::log_sync::relay::RelayClient,
    live: Vec<LiveFileRef>,
    local: Vec<Row>,
    previous: Vec<Row>,
    inventory: crate::log_sync::blob_transfer::FileInventory,
    head: Option<&mutation_log::SnapshotBody>,
) -> Result<Vec<Row>, String> {
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    let (rows, missing, inventory) = tokio::task::spawn_blocking(move || {
        let mut native: BTreeMap<_, _> = local.into_iter().map(|r| (r.path.clone(), r)).collect();
        let mut installed = restored(&home, &db, &key)?;
        let mut prior: BTreeMap<_, _> = previous.into_iter().map(|r| (r.path.clone(), r)).collect();
        let mut current = Vec::with_capacity(live.len());
        let mut missing = Vec::new();
        for item in live {
            let position = item.stamp.as_ref().map(|s| Position {
                signer: s.signer.clone(),
                stream: s.stream.clone(),
                seq: s.seq,
            });
            let pos = position.as_ref();
            let path = &item.path;
            let valid = |row: &Row| {
                matches(row, pos)
                    && row
                        .content_sha256
                        .as_ref()
                        .is_none_or(|s| *s == item.marker.sha256)
                    && attachment_source_bytes_ok(&item.marker, row)
            };
            if let Some(row) = native.remove(path) {
                if !valid(&row) {
                    return Err(INVALID.to_owned());
                }
                drain_chunk_rows(&mut native, path);
                current.push(row);
                continue;
            }
            let available =
                |row: &Row| inventory.available.get(&row.source.blob_id) == Some(&row.source.bytes);
            let mut references: Vec<_> = prior
                .remove(path)
                .into_iter()
                .chain(installed.remove(path))
                .filter(valid)
                .collect();
            if !references.iter().any(available) {
                if let Some(row) = signed(&home, &db, &key, path, pos)? {
                    if !valid(&row) {
                        return Err(INVALID.into());
                    }
                    if !references.contains(&row) {
                        references.push(row);
                    }
                }
            }
            if !references.iter().any(available) {
                if let Some(seed) =
                    attachment_cache::seed_for(&home, &db, &key, path, &item.marker.sha256)?
                {
                    if !valid(&seed) {
                        return Err(INVALID.into());
                    }
                    if !references.contains(&seed) {
                        references.push(seed);
                    }
                }
            }
            if let Some(at) = references.iter().position(available) {
                drain_chunk_rows(&mut native, path);
                current.push(references.remove(at));
            } else {
                // Chunk CAS rows are not independent live paths; drop them so
                // they cannot block publication while repair resolves the base.
                drain_chunk_rows(&mut native, path);
                missing.push(super::attachment_repair::Unavailable { item, references });
            }
        }
        // Orphan `:cNNNN` rows (deleted/superseded base) are not LiveFileRef keys.
        native.retain(|path, _| fold_db::storage::file_chunks::parse_chunk_path(path).is_none());
        if !native.is_empty() {
            return Err("a snapshot file has no pinned record".to_owned());
        }
        Ok((current, missing, inventory))
    })
    .await
    .map_err(|_| "attachment lookup stopped".to_owned())??;
    super::attachment_repair::finish(ctx, client, rows, missing, inventory, head).await
}

/// Bind the authenticated file to the exact write before advancing replay.
/// A failed local write leaves only an unreferenced, immutable metadata entry.
pub(super) async fn defer(
    ctx: &Ctx<'_>,
    header: &mutation_log::EntryHeader,
    record: &mut super::body::RecordChange,
    blob_id: String,
    bytes: u64,
) -> Result<(), String> {
    let super::body::RecordFile::Put(marker) = &record.file else {
        return Err(INVALID.into());
    };
    let file_name = super::attachment_name::for_change(&ctx.sealer, header, record)?;
    let stamp = super::apply::stamp_of(header);
    let write = ctx
        .store
        .db_ops()
        .records()
        .defer_replay_file(marker, &stamp)
        .map_err(|e| format!("cannot defer the received attachment: {e}"))?;
    let source = index::Source {
        blob_id,
        bytes,
        file_name: Some(file_name),
        position: Some(Position {
            signer: stamp.signer,
            stream: stamp.stream,
            seq: stamp.seq,
        }),
    };
    let digest = marker.sha256.clone();
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    tokio::task::spawn_blocking(move || {
        protect(&crate::host::owned::Tables::data_dir(&home, &db))?;
        attachment_cache::keep_position(&home, &db, &key, &digest, &source)
    })
    .await
    .map_err(|_| "attachment reference worker stopped")??;
    record.mutation.file = Some(marker.clone());
    record.mutation.file_write = Some(write);
    Ok(())
}
