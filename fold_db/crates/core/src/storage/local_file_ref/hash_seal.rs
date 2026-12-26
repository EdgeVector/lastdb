//! Streaming hash and snapshot seal for linked local files.

use super::catalog::{load_catalog, Entry};
use super::{invalid, MAX_RECORD_FILE_BYTES};
use crate::storage::disk_pack::{admit, run_node};
use crate::storage::error::StorageResult;
use lastdb_model::hex::hex_lower;
use lastdb_model::record_value::{FileChunk, FileChunks};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::Path;
use zeroize::Zeroizing;

/// Visit one verified, sealed reference at a time for a private snapshot CAS.
///
/// A chunked linked file yields one sealed row per `:cNNNN` path. A single-blob
/// file yields one row at the base path.
pub(in crate::storage) fn snapshot_rows(
    node: &Path,
    content_key: &[u8; 32],
    main_frontier: u64,
    mut accept: impl FnMut(String, Vec<u8>) -> StorageResult<()>,
) -> StorageResult<()> {
    let key = run_node::local_refs_key(content_key);
    for (path, entry) in load_catalog(node, &key)?.files {
        if !entry.is_live_at(main_frontier) {
            continue;
        }
        if !path.starts_with(crate::storage::format::RECORD_FILE_PREFIX) {
            return Err(invalid("snapshot reference has an invalid file key"));
        }
        if entry.size_bytes > MAX_RECORD_FILE_BYTES {
            seal_chunked_snapshot(content_key, &path, &entry, &mut accept)?;
        } else {
            let bytes = Zeroizing::new(super::read_verified_local_file(&entry)?);
            let (sha256, row) = crate::storage::format::metadata::seal_row(content_key, &bytes)
                .map_err(|error| invalid(format!("snapshot file encryption: {error}")))?;
            if sha256 != entry.blob_id {
                return Err(invalid("snapshot file differs from its reference marker"));
            }
            accept(path, row)?;
        }
    }
    Ok(())
}

fn seal_chunked_snapshot(
    content_key: &[u8; 32],
    base: &str,
    entry: &Entry,
    accept: &mut impl FnMut(String, Vec<u8>) -> StorageResult<()>,
) -> StorageResult<()> {
    let path = Path::new(&entry.path);
    let file = admit::open_nofollow_read(path)
        .map_err(|e| invalid(format!("local file {}: {e}", path.display())))?;
    let held = file
        .metadata()
        .map_err(|e| invalid(format!("local file {}: {e}", path.display())))?;
    if !held.is_file() || held.len() != entry.size_bytes {
        return Err(invalid(format!(
            "local file {} marker mismatch",
            path.display()
        )));
    }
    let mut reader = file.take(entry.size_bytes.saturating_add(1));
    let mut failure = None;
    let result = crate::storage::file_chunks::seal_each(
        content_key,
        &mut reader,
        entry.size_bytes,
        |chunk| {
            accept(
                crate::storage::file_chunks::chunk_path(base, chunk.index),
                chunk.sealed,
            )
            .map_err(|error| {
                let detail = error.to_string();
                failure = Some(error);
                detail
            })
        },
    );
    if let Some(error) = failure {
        return Err(error);
    }
    let (map, digest, total) = result.map_err(|e| invalid(format!("snapshot chunk seal: {e}")))?;
    if digest != entry.blob_id || total != entry.size_bytes || !map.is_well_formed(total) {
        return Err(invalid("snapshot file differs from its reference marker"));
    }
    Ok(())
}

pub(in crate::storage) fn sha256_regular_file(
    path: &Path,
    expected_size: Option<u64>,
) -> StorageResult<(u64, String, Option<FileChunks>)> {
    let display = path.display();
    let file = admit::open_nofollow_read(path)
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    let held = file
        .metadata()
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    if !held.is_file() {
        return Err(invalid(format!(
            "local file {display} is not a regular file"
        )));
    }
    let attach_limit = crate::storage::file_chunks::attach_limit();
    if held.len() > attach_limit {
        return Err(invalid(format!(
            "local file {display} is {} bytes; a record file holds at most {attach_limit} bytes",
            held.len()
        )));
    }
    if expected_size.is_some_and(|size| held.len() != size) {
        return Err(invalid(format!("local file {display} size mismatch")));
    }
    let chunked =
        crate::storage::file_chunks::write_enabled() && held.len() > MAX_RECORD_FILE_BYTES;
    let window = disk_format::versions::RECORD_FILE_CHUNK_BYTES as usize;
    let read_limit = expected_size.unwrap_or(held.len());
    let (mut reader, mut whole, mut buffer, mut seen) = (
        file.take(read_limit.saturating_add(1)),
        Sha256::new(),
        vec![0u8; if chunked { window } else { 65536 }],
        0u64,
    );
    let mut chunks = Vec::new();
    let mut chunk_hasher = Sha256::new();
    let mut chunk_filled = 0usize;
    while let count @ 1.. = reader.read(&mut buffer[chunk_filled..])? {
        seen = seen
            .checked_add(count as u64)
            .ok_or_else(|| invalid("length overflow"))?;
        if chunked {
            chunk_filled += count;
            if chunk_filled == window {
                whole.update(&buffer[..chunk_filled]);
                chunk_hasher.update(&buffer[..chunk_filled]);
                chunks.push(FileChunk {
                    size_bytes: chunk_filled as u64,
                    sha256: hex_lower(
                        std::mem::replace(&mut chunk_hasher, Sha256::new()).finalize(),
                    ),
                });
                chunk_filled = 0;
            }
        } else {
            whole.update(&buffer[..count]);
        }
    }
    if chunked && chunk_filled > 0 {
        whole.update(&buffer[..chunk_filled]);
        chunk_hasher.update(&buffer[..chunk_filled]);
        chunks.push(FileChunk {
            size_bytes: chunk_filled as u64,
            sha256: hex_lower(chunk_hasher.finalize()),
        });
    }
    if seen != held.len() {
        return Err(invalid(format!("local file {display} changed during hash")));
    }
    let digest = hex_lower(whole.finalize());
    let map = if chunked {
        let map = FileChunks {
            v: FileChunks::VERSION,
            chunk_bytes: disk_format::versions::RECORD_FILE_CHUNK_BYTES,
            chunks,
        };
        if !map.is_well_formed(seen) {
            return Err(invalid(format!(
                "local file {display} chunk map is inconsistent"
            )));
        }
        Some(map)
    } else {
        None
    };
    Ok((seen, digest, map))
}
