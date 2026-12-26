//! Install a chunked transfer into native CAS rows.

use std::path::Path;

use fold_db::record_value::{FileChunk, FileChunks, FileMarker};
use fold_db::schema::types::FileWrite;
use mutation_log::{EntryHeader, SealOpener};
use sha2::{Digest, Sha256};

use super::super::body::RecordChange;
use super::super::Ctx;

/// Open transfer envelopes, re-seal each window into native CAS, and set the write.
pub(super) fn prepare_chunked(
    ctx: &Ctx<'_>,
    header: &EntryHeader,
    change: &mut RecordChange,
    marker: &FileMarker,
    blob: Option<&Path>,
) -> Result<Option<&'static str>, String> {
    let map = change
        .chunks
        .as_ref()
        .ok_or_else(|| "a chunked transfer lacks its chunk map".to_owned())?;
    let digests = change
        .transfer_blobs
        .as_ref()
        .ok_or_else(|| "a chunked transfer lacks its blob digests".to_owned())?;
    if !map.is_well_formed(marker.size_bytes) || digests.len() != map.chunks.len() {
        return Ok(Some("a chunked transfer is inconsistent"));
    }
    let incoming = blob
        .and_then(Path::parent)
        .ok_or_else(|| "a fetched chunked transfer is missing on disk".to_owned())?
        .join(super::super::incoming::CHUNK_DIR);
    let records = ctx.store.db_ops().records();
    let mut rows = Vec::with_capacity(map.chunks.len());
    let mut built = Vec::with_capacity(map.chunks.len());
    let mut whole = Sha256::new();
    let mut total = 0u64;
    for (expected, digest) in map.chunks.iter().zip(digests.iter()) {
        let sealed = std::fs::read(incoming.join(digest))
            .map_err(|error| format!("cannot read a fetched chunk envelope: {error}"))?;
        let Some(plain) = ctx.sealer.open(header, &sealed) else {
            return Ok(Some("a chunk envelope does not open"));
        };
        let plain = zeroize::Zeroizing::new(plain);
        sha2::Digest::update(&mut whole, plain.as_slice());
        total = total.saturating_add(plain.len() as u64);
        let chunk_marker = FileMarker {
            missing: false,
            name: None,
            media_type: None,
            size_bytes: expected.size_bytes,
            sha256: expected.sha256.clone(),
        };
        if !super::super::files::is_file_of(&plain, &chunk_marker) {
            return Ok(Some("a chunk envelope does not match its entry"));
        }
        let (sha, row) = records
            .seal_chunk_plain(&plain)
            .map_err(|error| format!("a chunk could not be sealed: {error}"))?;
        if sha != expected.sha256 {
            return Ok(Some("a chunk envelope does not match its entry"));
        }
        built.push(FileChunk {
            size_bytes: expected.size_bytes,
            sha256: sha,
        });
        rows.push(row);
    }
    if total != marker.size_bytes
        || app_identity_crypto::hex_lower(&sha2::Digest::finalize(whole)) != marker.sha256
    {
        return Ok(Some("a chunked file does not match its record marker"));
    }
    let installed = FileChunks {
        v: FileChunks::VERSION,
        chunk_bytes: map.chunk_bytes,
        chunks: built,
    };
    let write = records
        .install_chunked_rows(marker.clone(), installed, rows)
        .map_err(|error| format!("a chunked file could not be installed: {error}"))?;
    if !matches!(&write, FileWrite::Chunks(file) if file.marker() == marker) {
        return Ok(Some("the file marker of a record is not canonical"));
    }
    let manifest =
        blob.ok_or_else(|| "a fetched chunked transfer is missing on disk".to_owned())?;
    if let Some(reason) =
        super::super::attachment_chunks::received::remember(ctx, header, change, marker, manifest)?
    {
        return Ok(Some(reason));
    }
    change.mutation.file = Some(marker.clone());
    change.mutation.file_write = Some(write);
    Ok(None)
}
