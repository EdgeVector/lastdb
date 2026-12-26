//! Keep every transfer chunk of a live file in the signed snapshot manifest.
//! Restore leaves these blobs on the relay; the sweep retains them while listed
//! and retires them when a later snapshot no longer names the file.

pub(super) mod received;

use std::collections::BTreeMap;

use fold_db::crypto::unified::open;
use fold_db::record_value::FileMarker;
use serde::Deserialize;
use zeroize::Zeroizing;

use super::attachment_index::{self as index, Row};
use super::snapshot_manifest::FileEntry;
use super::{attachment_links, file_store, snapshot_state, Ctx};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

pub(super) const PREFIX: &str = "attachments/chunks/";
const INVALID: &str = "the snapshot chunk references are inconsistent";

#[derive(Deserialize)]
struct Transfer {
    v: u8,
    size_bytes: u64,
    blob_id: String,
    chunk_bytes: u64,
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct Chunk {
    size_bytes: u64,
    sealed_blob_id: String,
    sealed_bytes: u64,
}

pub(super) fn live(links: &attachment_links::Cut) -> BTreeMap<String, FileMarker> {
    links
        .live
        .iter()
        .flatten()
        .filter(|item| item.marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES)
        .map(|item| (item.path.clone(), item.marker.clone()))
        .collect()
}

/// Add the chunk blobs named by each live file's authenticated transfer manifest.
pub(super) async fn include(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    live: BTreeMap<String, FileMarker>,
    index_bytes: &[u8],
    files: &mut Vec<FileEntry>,
) -> Result<(), String> {
    if live.is_empty() {
        return Ok(());
    }
    let db = &ctx.database_id;
    let key = ctx.sealer.content_key();
    let plain = Zeroizing::new(open(key, &index::binding(db), index_bytes).map_err(|_| INVALID)?);
    let rows: Vec<Row> = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    let held = client.snapshot_inventory(db).await?.available;
    let mut chunks = BTreeMap::new();
    for row in rows {
        let Some(marker) = live.get(&row.path) else {
            continue;
        };
        let sealed = manifest_bytes(ctx, client, &row).await?;
        let position = row.source.position.as_ref().ok_or(INVALID)?;
        let bound = index::position_data(db, position)?;
        let plain = Zeroizing::new(open(key, &bound, &sealed).map_err(|_| INVALID)?);
        let transfer: Transfer = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
        if transfer.v != 1
            || transfer.size_bytes != marker.size_bytes
            || transfer.blob_id != marker.sha256
            || transfer.chunk_bytes != disk_format::versions::RECORD_FILE_CHUNK_BYTES
            || transfer.chunks.len() < 2
        {
            return Err(INVALID.into());
        }
        let mut total = 0u64;
        for chunk in transfer.chunks {
            total = total.checked_add(chunk.size_bytes).ok_or(INVALID)?;
            if !relay_protocol::is_hex64(&chunk.sealed_blob_id)
                || chunk.size_bytes == 0
                || chunk
                    .size_bytes
                    .checked_add(disk_format::versions::ENVELOPE_OVERHEAD)
                    != Some(chunk.sealed_bytes)
            {
                return Err(INVALID.into());
            }
            if held.get(&chunk.sealed_blob_id) != Some(&chunk.sealed_bytes) {
                return Err(
                    "a referenced file chunk is missing, retry the snapshot before cleanup".into(),
                );
            }
            if chunks
                .insert(chunk.sealed_blob_id, chunk.sealed_bytes)
                .is_some_and(|previous| previous != chunk.sealed_bytes)
            {
                return Err(INVALID.into());
            }
        }
        if total != marker.size_bytes {
            return Err(INVALID.into());
        }
    }
    for (n, (blob_id, bytes)) in chunks.into_iter().enumerate() {
        files.push(FileEntry {
            path: format!("{PREFIX}{n:08x}"),
            blob_id,
            bytes,
        });
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    if files.len() > relay_protocol::MAX_MANIFEST_FILES {
        return Err("a snapshot lists too many files".into());
    }
    Ok(())
}

async fn manifest_bytes(ctx: &Ctx<'_>, client: &RelayClient, row: &Row) -> Result<Vec<u8>, String> {
    let source = &row.source;
    if source.bytes > index::MAX_BYTES || row.content_sha256.is_none() {
        return Err(INVALID.into());
    }
    let root = snapshot_state::dir(&ctx.host.home, &ctx.database_id);
    let cached = source
        .file_name
        .as_deref()
        .and_then(|name| {
            file_store::find(&root, name, &source.blob_id, source.bytes)
                .ok()
                .flatten()
        })
        .and_then(|path| {
            disk::read_limited(&path, source.bytes as usize)
                .ok()
                .flatten()
        })
        .filter(|bytes| {
            bytes.len() as u64 == source.bytes && index::digest(bytes) == source.blob_id
        });
    let bytes = match cached {
        Some(bytes) => bytes,
        None => client
            .snapshot_object(&ctx.database_id, &source.blob_id, source.bytes)
            .await?
            .ok_or(INVALID)?,
    };
    if bytes.len() as u64 != source.bytes || index::digest(&bytes) != source.blob_id {
        return Err(INVALID.into());
    }
    Ok(bytes)
}
