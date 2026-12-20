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
pub(super) const NEED_LOCAL: &str = "a local file needs its first verified upload";
const MISSING: &str = "a live record has no confirmed attachment on the relay";

pub(super) struct Cut {
    pub(super) linked: bool,
    pub(super) live: Option<Vec<LiveFileRef>>,
}

fn file(data: &Path) -> PathBuf {
    data.join(disk_format::layout::CAS_DIR)
        .join("attachment-index-v2")
}

pub(super) fn install(data: &Path, bytes: &[u8]) -> Result<(), String> {
    disk::write_private(&file(data), bytes).map_err(|_| INVALID.to_owned())
}

fn restored(home: &Path, db: &str, key: &[u8; 32]) -> Result<BTreeMap<String, Row>, String> {
    if !relay_protocol::is_hex64(db) {
        return Err(INVALID.into());
    }
    let data = crate::host::owned::Tables::data_dir(home, db);
    let Some(bytes) = disk::read_limited(&file(&data), relay_protocol::MANIFEST_LIMIT as usize)
        .map_err(|_| INVALID)?
    else {
        return Ok(BTreeMap::new());
    };
    let plain = Zeroizing::new(open(key, &index::binding(db), &bytes).map_err(|_| INVALID)?);
    let rows: Vec<Row> = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    Ok(rows.into_iter().map(|r| (r.path.clone(), r)).collect())
}

fn matches(row: &Row, position: Option<&Position>) -> bool {
    row.source
        .position
        .as_ref()
        .is_none_or(|p| position.is_none_or(|v| p == v))
}

fn signed(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    path: &str,
    position: Option<&Position>,
) -> Result<Option<Row>, String> {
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
) -> Result<Option<Row>, String> {
    if let Some(row) = signed(home, db, key, path, position)? {
        return Ok(Some(row));
    }
    Ok(restored(home, db, key)?
        .remove(path)
        .filter(|row| matches(row, position)))
}

/// Record membership is pinned. An empty local store cannot drop an unopened file.
pub(super) async fn complete(
    ctx: &Ctx<'_>,
    live: Vec<LiveFileRef>,
    local: Vec<Row>,
    previous: Vec<Row>,
    held: BTreeMap<String, u64>,
) -> Result<Vec<Row>, String> {
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    tokio::task::spawn_blocking(move || {
        let mut native: BTreeMap<_, _> = local.into_iter().map(|r| (r.path.clone(), r)).collect();
        let mut installed = restored(&home, &db, &key)?;
        let mut prior: BTreeMap<_, _> = previous.into_iter().map(|r| (r.path.clone(), r)).collect();
        let mut current = Vec::with_capacity(live.len());
        for item in live {
            let position = item.stamp.map(|s| Position {
                signer: s.signer,
                stream: s.stream,
                seq: s.seq,
            });
            let pos = position.as_ref();
            let path = item.path;
            let row = if let Some(row) = native.remove(&path) {
                row
            } else {
                let row = signed(&home, &db, &key, &path, pos)?
                    .or_else(|| installed.remove(&path).filter(|r| matches(r, pos)))
                    .or_else(|| prior.remove(&path).filter(|r| matches(r, pos)))
                    .ok_or(NEED_LOCAL)?;
                if held.get(&row.source.blob_id) != Some(&row.source.bytes) {
                    return Err(MISSING.into());
                }
                row
            };
            if !matches(&row, pos)
                || row
                    .content_sha256
                    .as_ref()
                    .is_some_and(|s| *s != item.marker.sha256)
                || item
                    .marker
                    .size_bytes
                    .checked_add(disk_format::versions::ENVELOPE_OVERHEAD)
                    != Some(row.source.bytes)
            {
                return Err(INVALID.into());
            }
            current.push(row);
        }
        if !native.is_empty() {
            return Err("a snapshot file has no pinned record".into());
        }
        current.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(current)
    })
    .await
    .map_err(|_| "attachment lookup stopped".to_owned())?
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
        attachment_cache::keep_position(&home, &db, &key, &digest, &source)
    })
    .await
    .map_err(|_| "attachment reference worker stopped")??;
    record.mutation.file = Some(marker.clone());
    record.mutation.file_write = Some(write);
    Ok(())
}
