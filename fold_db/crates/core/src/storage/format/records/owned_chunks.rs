//! Open and install chunked owned record files from CAS rows.

use crate::error::FoldDbError;
use crate::schema::types::FileWrite;
use crate::storage::disk_pack::PackKvStore;
use crate::storage::file_chunks;
use crate::storage::format::metadata::{decrypt_file_row, require_row};
use crate::storage::format::records::RecordFormat;
use crate::storage::local_file_ref;
use lastdb_model::hex::hex_lower;
use lastdb_model::record_value::{FileChunks, FileMarker};
use sha2::{Digest, Sha256};

fn inv(detail: impl Into<String>) -> FoldDbError {
    FoldDbError::Schema(crate::schema::types::SchemaError::InvalidData(
        detail.into(),
    ))
}

/// Load sealed CAS chunk rows for a chunked record file, in index order.
pub(super) async fn read_chunked_rows(
    cas: &PackKvStore,
    base: &str,
    map: &FileChunks,
) -> Result<Option<Vec<Vec<u8>>>, FoldDbError> {
    let mut rows = Vec::with_capacity(map.chunks.len());
    for index in 0..map.chunks.len() {
        let path = file_chunks::chunk_path(base, index as u32);
        let Some(row) = cas.get(path.as_bytes()).await? else {
            return Ok(None);
        };
        rows.push(row);
    }
    Ok(Some(rows))
}

/// Verify sealed rows and raise `min_reader` for chunked files.
pub(super) fn install_chunked_rows(
    format: &RecordFormat,
    file_marker: FileMarker,
    map: FileChunks,
    rows: Vec<Vec<u8>>,
) -> Result<FileWrite, FoldDbError> {
    if !map.is_well_formed(file_marker.size_bytes) || rows.len() != map.chunks.len() {
        return Err(inv("chunked file rows are inconsistent"));
    }
    for (expected, row) in map.chunks.iter().zip(rows.iter()) {
        let chunk_marker = FileMarker {
            missing: false,
            name: None,
            media_type: None,
            size_bytes: expected.size_bytes,
            sha256: expected.sha256.clone(),
        };
        require_row(&format.content_key, &chunk_marker, row).map_err(FoldDbError::Schema)?;
    }
    let data = local_file_ref::node_dir(&format.runtime).map_err(|e| inv(e.to_string()))?;
    crate::storage::disk_pack::require_chunked_file_reader(&data)
        .map_err(|e| inv(e.to_string()))?;
    Ok(format.issuer.issue_chunks(file_marker, map, rows))
}

/// Decrypt each CAS chunk in order into one plaintext buffer.
///
/// At most one sealed row and one plaintext window are held besides the output.
pub(super) async fn open_chunked_owned(
    cas: &PackKvStore,
    content_key: &[u8; 32],
    base: &str,
    marker: &FileMarker,
    chunks: &FileChunks,
) -> Result<Option<Vec<u8>>, FoldDbError> {
    if !chunks.is_well_formed(marker.size_bytes) {
        return Err(file_chunks::inconsistent());
    }
    let mut plain = Vec::new();
    let mut whole = Sha256::new();
    let mut written = 0u64;
    for (index, expected) in chunks.chunks.iter().enumerate() {
        let path = file_chunks::chunk_path(base, index as u32);
        let Some(row) = cas.get(path.as_bytes()).await? else {
            return Ok(None);
        };
        let chunk_marker = FileMarker {
            missing: false,
            name: None,
            media_type: None,
            size_bytes: expected.size_bytes,
            sha256: expected.sha256.clone(),
        };
        let window = decrypt_file_row(content_key, &chunk_marker, &row)?;
        whole.update(&window);
        written = written
            .checked_add(window.len() as u64)
            .ok_or_else(file_chunks::inconsistent)?;
        plain.extend_from_slice(&window);
    }
    if written != marker.size_bytes || hex_lower(whole.finalize()) != marker.sha256 {
        return Err(file_chunks::inconsistent());
    }
    Ok(Some(plain))
}

impl RecordFormat {
    /// Decrypt and verify one stored chunk at a time, writing each to `writer`.
    pub(crate) async fn stream_chunked_file(
        &self,
        base: &str,
        marker: &FileMarker,
        chunks: &FileChunks,
        writer: &mut (dyn std::io::Write + Send),
    ) -> Result<bool, FoldDbError> {
        if !chunks.is_well_formed(marker.size_bytes) {
            return Err(file_chunks::inconsistent());
        }
        let cas = self.cas();
        let mut whole = Sha256::new();
        let mut written = 0u64;
        for (index, expected) in chunks.chunks.iter().enumerate() {
            let path = file_chunks::chunk_path(base, index as u32);
            let Some(row) = cas.get(path.as_bytes()).await? else {
                return Ok(false);
            };
            let chunk_marker = FileMarker {
                missing: false,
                name: None,
                media_type: None,
                size_bytes: expected.size_bytes,
                sha256: expected.sha256.clone(),
            };
            let window =
                zeroize::Zeroizing::new(decrypt_file_row(&self.content_key, &chunk_marker, &row)?);
            whole.update(&*window);
            written = written
                .checked_add(window.len() as u64)
                .ok_or_else(file_chunks::inconsistent)?;
            writer
                .write_all(&window)
                .map_err(|e| FoldDbError::Database(e.to_string()))?;
        }
        if written != marker.size_bytes || hex_lower(whole.finalize()) != marker.sha256 {
            return Err(file_chunks::inconsistent());
        }
        Ok(true)
    }
}
