//! Transfer-manifest capture for chunked linked record files.
//!
//! `DataBody.file` names a small sealed JSON manifest. Each 16 MiB plaintext
//! window is sealed with the same position-bound transfer seal and staged as
//! an extra spool blob whose digest the manifest lists.

use super::super::author::CaptureAuthor;
use super::super::disk::staged::{StagedChunk, Stager};
use super::invalid;
use crate::schema::types::LocalFileReference;
use crate::storage::disk_pack::admit;
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::file_chunks;
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_value::{FileChunk, FileChunks};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::PathBuf;

/// Sealed transfer bytes for one chunked file write: manifest + chunk envelopes.
pub(super) struct Transfer {
    pub(super) manifest: Vec<u8>,
    pub(super) chunks: Vec<StagedChunk>,
    pub(super) map: FileChunks,
    pub(super) blob_digests: Vec<String>,
    pub(super) blob_bytes: Vec<u64>,
}

#[derive(Serialize)]
struct Manifest<'a> {
    v: u8,
    size_bytes: u64,
    blob_id: &'a str,
    chunk_bytes: u64,
    chunks: Vec<ManifestChunk<'a>>,
}

#[derive(Serialize)]
struct ManifestChunk<'a> {
    size_bytes: u64,
    blob_id: &'a str,
    sealed_blob_id: &'a str,
    /// Sealed envelope length of `sealed_blob_id` on the relay.
    sealed_bytes: u64,
}

/// Stream-seal a linked chunked file into a transfer manifest and chunk blobs.
pub(super) fn seal_linked(
    author: &dyn CaptureAuthor,
    seq: u64,
    local: &LocalFileReference,
    admit: &impl Fn(&LocalFileReference) -> Option<PathBuf>,
    staging: &std::path::Path,
) -> StorageResult<Transfer> {
    let marker = local.marker();
    let map = local
        .chunks()
        .filter(|m| m.is_well_formed(marker.size_bytes))
        .ok_or_else(|| invalid("accepted chunked file has no well-formed map"))?;
    let path = admit(local).ok_or_else(|| invalid("accepted local file was not issued"))?;
    let file = admit::open_nofollow_read(&path)
        .map_err(|_| invalid("accepted local file is not available"))?;
    let held = file
        .metadata()
        .map_err(|_| invalid("accepted local file is not available"))?;
    if !held.is_file() || held.len() != marker.size_bytes {
        return Err(invalid("accepted local file does not match its marker"));
    }
    let window = usize::try_from(file_chunks::chunk_bytes())
        .map_err(|_| invalid("chunk window is not addressable"))?;
    let mut reader = file.take(marker.size_bytes.saturating_add(1));
    let mut whole = Sha256::new();
    let stager = Stager::new(staging)?;
    let mut sealed_chunks = Vec::with_capacity(map.chunks.len());
    let mut digests = Vec::with_capacity(map.chunks.len());
    let mut built = Vec::with_capacity(map.chunks.len());
    for expected in &map.chunks {
        let mut plain = vec![0u8; window];
        let read = read_exact_window(&mut reader, &mut plain)?;
        if read as u64 != expected.size_bytes {
            return Err(invalid("accepted local file does not match its chunk map"));
        }
        plain.truncate(read);
        whole.update(&plain);
        let digest = sha256_hex(&plain);
        if digest != expected.sha256 {
            return Err(invalid("accepted local file does not match its chunk map"));
        }
        let sealed = author
            .seal_file(seq, &plain)
            .map_err(|detail| StorageError::InvalidOperation(format!("cannot seal: {detail}")))?;
        digests.push(sha256_hex(&sealed));
        built.push(FileChunk {
            size_bytes: expected.size_bytes,
            sha256: digest,
        });
        sealed_chunks.push(stager.push(&sealed)?);
    }
    let blob_bytes: Vec<u64> = sealed_chunks.iter().map(|b| b.len() as u64).collect();
    if reader.read(&mut [0u8; 1])? != 0 {
        return Err(invalid("accepted local file does not match its marker"));
    }
    let whole_digest = lastdb_model::hex::hex_lower(whole.finalize());
    if whole_digest != marker.sha256 {
        return Err(invalid("accepted local file does not match its marker"));
    }
    let manifest = Manifest {
        v: 1,
        size_bytes: marker.size_bytes,
        blob_id: &marker.sha256,
        chunk_bytes: map.chunk_bytes,
        chunks: built
            .iter()
            .zip(digests.iter())
            .zip(blob_bytes.iter())
            .map(|((chunk, blob), &sealed_bytes)| ManifestChunk {
                size_bytes: chunk.size_bytes,
                blob_id: &chunk.sha256,
                sealed_blob_id: blob,
                sealed_bytes,
            })
            .collect(),
    };
    let plain = serde_json::to_vec(&manifest)
        .map_err(|_| invalid("chunk transfer manifest is not canonical"))?;
    let sealed_manifest = author
        .seal_file(seq, &plain)
        .map_err(|detail| StorageError::InvalidOperation(format!("cannot seal: {detail}")))?;
    Ok(Transfer {
        manifest: sealed_manifest,
        chunks: sealed_chunks,
        map: FileChunks {
            v: FileChunks::VERSION,
            chunk_bytes: map.chunk_bytes,
            chunks: built,
        },
        blob_digests: digests,
        blob_bytes,
    })
}

fn read_exact_window(reader: &mut impl Read, buf: &mut [u8]) -> StorageResult<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(invalid("accepted local file is not available")),
        }
    }
    Ok(filled)
}
