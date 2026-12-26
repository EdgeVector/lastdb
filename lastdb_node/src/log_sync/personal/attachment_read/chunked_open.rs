//! Open a chunked named attachment from its sealed transfer manifest + chunk envelopes.

use fold_db::crypto::unified::open;
use fold_db::record_value::FileMarker;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::super::attachment_index::{self, Row};
use super::super::files;
use crate::log_sync::relay::RelayClient;

const INVALID: &str = "the chunked attachment transfer is inconsistent";
const UNAVAILABLE: &str = "the record file could not be read";

#[derive(Deserialize)]
struct Manifest {
    v: u8,
    size_bytes: u64,
    blob_id: String,
    chunk_bytes: u64,
    chunks: Vec<ManifestChunk>,
}

#[derive(Deserialize)]
struct ManifestChunk {
    size_bytes: u64,
    blob_id: String,
    sealed_blob_id: String,
    sealed_bytes: u64,
}

/// True when this attachment index row is a chunked transfer manifest.
pub(super) fn is_chunked_transfer(marker: &FileMarker, row: &Row) -> bool {
    marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES
        && row.content_sha256.as_ref() == Some(&marker.sha256)
        && row.source.position.is_some()
        && row.source.bytes < marker.size_bytes
}

/// Open the sealed transfer manifest and every named chunk envelope into one plaintext.
pub(super) async fn open_from_manifest(
    client: &RelayClient,
    database_id: &str,
    key: &[u8; 32],
    row: &Row,
    sealed_manifest: &[u8],
    marker: &FileMarker,
) -> Result<Vec<u8>, String> {
    let position = row.source.position.as_ref().ok_or(INVALID)?;
    let bound = attachment_index::position_data(database_id, position)?;
    if sealed_manifest.len() as u64 != row.source.bytes
        || attachment_index::digest(sealed_manifest) != row.source.blob_id
    {
        return Err(INVALID.into());
    }
    let plain = Zeroizing::new(open(key, &bound, sealed_manifest).map_err(|_| INVALID)?);
    let manifest: Manifest = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    if !manifest_ok(&manifest, marker, row) {
        return Err(INVALID.into());
    }
    let mut out = Vec::new();
    let mut whole = Sha256::new();
    let mut written = 0u64;
    for chunk in &manifest.chunks {
        if !chunk_ok(chunk) {
            return Err(INVALID.into());
        }
        let sealed = client
            .snapshot_object(database_id, &chunk.sealed_blob_id, chunk.sealed_bytes)
            .await?
            .ok_or_else(|| UNAVAILABLE.to_owned())?;
        if sealed.len() as u64 != chunk.sealed_bytes
            || attachment_index::digest(&sealed) != chunk.sealed_blob_id
        {
            return Err(INVALID.into());
        }
        let window = Zeroizing::new(open(key, &bound, &sealed).map_err(|_| INVALID)?);
        if window.len() as u64 != chunk.size_bytes || files::sha256_hex(&window) != chunk.blob_id {
            return Err(INVALID.into());
        }
        whole.update(&window);
        written = written.checked_add(window.len() as u64).ok_or(INVALID)?;
        out.extend_from_slice(&window);
    }
    if written != marker.size_bytes
        || app_identity_crypto::hex_lower(&whole.finalize()) != marker.sha256
    {
        return Err(INVALID.into());
    }
    Ok(out)
}

fn manifest_ok(manifest: &Manifest, marker: &FileMarker, row: &Row) -> bool {
    manifest.v == 1
        && manifest.size_bytes == marker.size_bytes
        && manifest.blob_id == marker.sha256
        && manifest.chunk_bytes == disk_format::versions::RECORD_FILE_CHUNK_BYTES
        && manifest.chunks.len() >= 2
        && row
            .content_sha256
            .as_ref()
            .is_none_or(|s| s == &marker.sha256)
}

fn chunk_ok(chunk: &ManifestChunk) -> bool {
    chunk.size_bytes > 0
        && chunk.sealed_bytes >= files::ENVELOPE_OVERHEAD
        && chunk.sealed_bytes <= attachment_index::MAX_BYTES
        && relay_protocol::is_hex64(&chunk.blob_id)
        && relay_protocol::is_hex64(&chunk.sealed_blob_id)
}
