//! Native 16 MiB record-file chunking (default-off write path).
//!
//! When [`write_enabled`] is false, attach limits and storage stay on the
//! single-blob [`MAX_RECORD_FILE_BYTES`] path. When it is true, a file larger
//! than that limit is sealed as ordered CAS rows at `{record_file_path}:cNNNN`
//! and the record carries a [`FileChunks`] map. Readers of this build always
//! understand that map; only new chunked writes are gated.

use crate::error::FoldDbError;
use crate::schema::types::SchemaError;
use crate::storage::format::metadata::{decrypt_file_row, seal_row};
use crate::storage::MAX_RECORD_FILE_BYTES;
use lastdb_model::hex::{hex_lower, sha256_hex};
use lastdb_model::record_value::{FileChunk, FileChunks, FileMarker};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};

/// Process environment that enables writing chunked record files.
pub const FLAG: &str = "LASTDB_FILE_CHUNKS";

const INV: &str = "record file chunks are inconsistent";

/// True when this process may attach a file above the single-blob limit.
#[must_use]
pub fn write_enabled() -> bool {
    crate::platform::env_flag::var_truthy(FLAG)
}

/// Attach size ceiling: chunked cap when the flag is on, else the single-blob cap.
#[must_use]
pub fn attach_limit() -> u64 {
    if write_enabled() {
        disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES
    } else {
        MAX_RECORD_FILE_BYTES
    }
}

/// Nominal plaintext window of one chunk.
#[must_use]
pub fn chunk_bytes() -> u64 {
    disk_format::versions::RECORD_FILE_CHUNK_BYTES
}

/// CAS key for chunk `index` under the record's base file path.
#[must_use]
pub fn chunk_path(base: &str, index: u32) -> String {
    format!("{base}:c{index:04}")
}

/// Split a chunk CAS key into `(base_record_file_path, index)`.
#[must_use]
pub fn parse_chunk_path(path: &str) -> Option<(&str, u32)> {
    let (base, tail) = path.rsplit_once(":c")?;
    if tail.len() != 4 || !tail.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let index = tail.parse().ok()?;
    Some((base, index))
}

/// True when `path` is a chunk CAS key (`…:cNNNN`).
#[must_use]
pub fn is_chunk_path(path: &str) -> bool {
    parse_chunk_path(path).is_some()
}

/// One sealed plaintext window ready for CAS or upload.
pub struct SealedChunk {
    pub index: u32,
    pub plain_sha256: String,
    pub size_bytes: u64,
    pub sealed: Vec<u8>,
}

/// Stream `reader` into 16 MiB windows, seal each, and return the chunk map.
///
/// The returned sealed rows are owned by the caller. Input is read
/// incrementally; at most one plaintext window is held while sealing.
pub fn seal_stream(
    content_key: &[u8; 32],
    reader: &mut impl Read,
    max_total: u64,
) -> Result<(FileChunks, Vec<SealedChunk>, String, u64), FoldDbError> {
    let window = usize::try_from(chunk_bytes()).map_err(|_| schema_inv(INV))?;
    let mut whole = Sha256::new();
    let mut total = 0u64;
    let mut chunks = Vec::new();
    let mut sealed_rows = Vec::new();
    let mut index = 0u32;
    loop {
        let mut plain = vec![0u8; window];
        let read = read_window(reader, &mut plain)?;
        if read == 0 {
            break;
        }
        plain.truncate(read);
        total = total
            .checked_add(read as u64)
            .filter(|n| *n <= max_total)
            .ok_or_else(|| schema_inv("the chunked file exceeds its size limit"))?;
        whole.update(&plain);
        let (sha256, sealed) = seal_row(content_key, &plain)?;
        if sha256_hex(&plain) != sha256 {
            return Err(schema_inv(INV));
        }
        chunks.push(FileChunk {
            size_bytes: read as u64,
            sha256: sha256.clone(),
        });
        sealed_rows.push(SealedChunk {
            index,
            plain_sha256: sha256,
            size_bytes: read as u64,
            sealed,
        });
        index = index
            .checked_add(1)
            .ok_or_else(|| schema_inv("too many file chunks"))?;
        if read < window {
            break;
        }
    }
    let map = FileChunks {
        v: FileChunks::VERSION,
        chunk_bytes: chunk_bytes(),
        chunks,
    };
    let digest = sha256_hex_from(whole);
    if !map.is_well_formed(total) {
        return Err(schema_inv(INV));
    }
    Ok((map, sealed_rows, digest, total))
}

/// Decrypt sealed chunks in index order and write the whole plaintext to `writer`.
///
/// `sealed[i]` must be the sealed bytes of `chunks.chunks[i]`.
pub fn open_stream(
    content_key: &[u8; 32],
    marker: &FileMarker,
    chunks: &FileChunks,
    sealed: &[&[u8]],
    writer: &mut impl Write,
) -> Result<(), FoldDbError> {
    if !chunks.is_well_formed(marker.size_bytes) || sealed.len() != chunks.chunks.len() {
        return Err(schema_inv(INV));
    }
    let mut whole = Sha256::new();
    let mut written = 0u64;
    for (expected, row) in chunks.chunks.iter().zip(sealed.iter()) {
        let chunk_marker = FileMarker {
            missing: false,
            name: None,
            media_type: None,
            size_bytes: expected.size_bytes,
            sha256: expected.sha256.clone(),
        };
        let plain = decrypt_file_row(content_key, &chunk_marker, row)?;
        whole.update(&plain);
        written = written
            .checked_add(plain.len() as u64)
            .ok_or_else(|| schema_inv(INV))?;
        writer
            .write_all(&plain)
            .map_err(|e| FoldDbError::Schema(SchemaError::InvalidData(e.to_string())))?;
    }
    if written != marker.size_bytes || sha256_hex_from(whole) != marker.sha256 {
        return Err(schema_inv(INV));
    }
    Ok(())
}

fn read_window(reader: &mut impl Read, buf: &mut [u8]) -> Result<usize, FoldDbError> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(FoldDbError::Schema(SchemaError::InvalidData(e.to_string()))),
        }
    }
    Ok(filled)
}

fn sha256_hex_from(digest: Sha256) -> String {
    hex_lower(digest.finalize())
}

fn schema_inv(detail: impl Into<String>) -> FoldDbError {
    FoldDbError::Schema(SchemaError::InvalidData(detail.into()))
}

/// Shared invalid-chunk-map error for callers outside this module.
pub(crate) fn inconsistent() -> FoldDbError {
    schema_inv(INV)
}
