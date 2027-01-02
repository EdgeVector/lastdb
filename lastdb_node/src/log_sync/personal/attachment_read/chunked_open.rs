//! Open a chunked named attachment from its sealed transfer manifest + chunk envelopes.

use fold_db::crypto::unified::open;
use fold_db::record_value::FileMarker;
use lastdb_api::TransferDirection;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::super::attachment_index::{self, Row};
use super::super::files;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::transfer_progress;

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
    watch: Option<transfer_progress::Watch>,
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
    let stream = super::export::active(marker);
    let mut resume = stream
        .as_ref()
        .map(|s| super::resume::Resume::new(s.home(), database_id, &row.source.blob_id));
    let manifest_sealed = row.source.bytes;
    let chunk_bytes: u64 = manifest.chunks.iter().map(|chunk| chunk.sealed_bytes).sum();
    let bytes_total = manifest_sealed.saturating_add(chunk_bytes);
    let chunks_total = Some(1 + manifest.chunks.len() as u64);
    let counted_manifest = watch.is_some();
    let mut watch = watch.unwrap_or_else(|| {
        transfer_progress::Watch::start(
            &marker.sha256,
            TransferDirection::Down,
            bytes_total,
            chunks_total,
        )
    });
    watch.set_totals(bytes_total, chunks_total);
    let download = async {
        let mut out = Vec::new();
        let mut whole = Sha256::new();
        let mut written = 0u64;
        // A cached manifest is already local; a fetched one was counted earlier.
        if !counted_manifest {
            transfer_progress::begin_blob(manifest_sealed);
            transfer_progress::chunk_done();
        }
        let mut base = manifest_sealed;
        for chunk in &manifest.chunks {
            if !chunk_ok(chunk) {
                return Err(INVALID.into());
            }
            transfer_progress::begin_blob(base);
            let (sealed, window) =
                fetch_chunk(client, database_id, key, &bound, chunk, resume.as_ref()).await?;
            if let Some(resume) = &resume {
                resume.keep(&chunk.sealed_blob_id, &sealed);
            }
            drop(sealed);
            whole.update(&window);
            written = written.checked_add(window.len() as u64).ok_or(INVALID)?;
            base = base.saturating_add(chunk.sealed_bytes);
            transfer_progress::chunk_done();
            if let Some(stream) = &stream {
                std::io::Write::write_all(&mut stream.as_ref(), &window)
                    .map_err(|_| UNAVAILABLE.to_owned())?;
            } else {
                out.extend_from_slice(&window);
            }
        }
        let valid = written == marker.size_bytes
            && app_identity_crypto::hex_lower(&whole.finalize()) == marker.sha256;
        if let Some(resume) = &mut resume {
            resume.finish();
        }
        if !valid {
            return Err(INVALID.into());
        }
        if let Some(stream) = stream {
            stream.finish(marker)?;
        }
        Ok(out)
    };
    let result = watch.scope(download).await;
    watch.end(result.is_ok());
    result
}

async fn fetch_chunk(
    client: &RelayClient,
    database_id: &str,
    key: &[u8; 32],
    bound: &[u8],
    chunk: &ManifestChunk,
    resume: Option<&super::resume::Resume>,
) -> Result<(Vec<u8>, Zeroizing<Vec<u8>>), String> {
    let cached = resume.and_then(|r| r.get(&chunk.sealed_blob_id, chunk.sealed_bytes));
    let sealed = if let Some(sealed) = cached {
        sealed
    } else {
        let first = client
            .snapshot_object(database_id, &chunk.sealed_blob_id, chunk.sealed_bytes)
            .await;
        match first {
            Err(error) if resume.is_some() => {
                if crate::host::cloud_sync::is_payment_refusal(&error)
                    || super::super::is_retired(&error)
                {
                    return Err(error);
                }
                client
                    .snapshot_object(database_id, &chunk.sealed_blob_id, chunk.sealed_bytes)
                    .await?
                    .ok_or_else(|| UNAVAILABLE.to_owned())?
            }
            other => other?.ok_or_else(|| UNAVAILABLE.to_owned())?,
        }
    };
    if sealed.len() as u64 != chunk.sealed_bytes
        || attachment_index::digest(&sealed) != chunk.sealed_blob_id
    {
        return Err(INVALID.into());
    }
    let window = Zeroizing::new(open(key, bound, &sealed).map_err(|_| INVALID)?);
    if window.len() as u64 != chunk.size_bytes || files::sha256_hex(&window) != chunk.blob_id {
        return Err(INVALID.into());
    }
    Ok((sealed, window))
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
