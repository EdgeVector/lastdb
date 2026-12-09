//! Original bytes and a thumbnail for one social record.
//!
//! An original is staged outside the home, linked the way the app socket links
//! a file, and removed after the write commits it into the spool. A thumbnail
//! is an inline file of at most [`MAX_INLINE_FILE_BYTES`].

use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use base64::Engine;
use fold_db::fold_db_core::FoldDB;
use fold_db::record_value::{FileMarker, InlineFile, InlineWrite, MAX_INLINE_FILE_BYTES};
use fold_db::schema::types::{FileWrite, KeyValue, Mutation};
use sha2::{Digest, Sha256};

const UNUSABLE: &str =
    "the file cannot be linked: it must be a regular file outside the LastDB home";

pub(super) struct StagedOriginal {
    _file: TempFile,
}

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(super) fn content_hash(bytes: &[u8]) -> String {
    fold_db::hex::hex_lower(&Sha256::digest(bytes))
}

/// Link `bytes` as the record's original. The returned guard deletes the
/// staged file when dropped, which must be after the write commits.
///
/// # Errors
///
/// The bytes are over the record-file limit, or the staged file is not a
/// regular file outside the home.
pub(super) async fn attach_original(
    store: &FoldDB,
    home: &Path,
    mutation: &mut Mutation,
    name: Option<String>,
    media_type: Option<String>,
    bytes: &[u8],
) -> Result<StagedOriginal, String> {
    let limit = fold_db::storage::MAX_RECORD_FILE_BYTES;
    if bytes.len() as u64 > limit {
        return Err(format!(
            "the file is {} bytes; a record file holds at most {limit} bytes",
            bytes.len()
        ));
    }
    let staged = stage(home, bytes)?;
    let write = store
        .db_ops()
        .records()
        .reference_local_file(&staged.0, name, media_type)
        .await
        .map_err(|_| UNUSABLE.to_owned())?;
    let FileWrite::LocalPath(reference) = &write else {
        return Err("a local file reference is a local path".into());
    };
    mutation.file = Some(reference.marker().clone());
    mutation.file_write = Some(write);
    Ok(StagedOriginal { _file: staged })
}

pub(super) fn attach_inline(
    mutation: &mut Mutation,
    name: Option<String>,
    media_type: Option<String>,
    bytes: &[u8],
) -> Result<(), String> {
    if bytes.len() > MAX_INLINE_FILE_BYTES {
        return Err(format!(
            "the inline file is {} bytes; an inline file holds at most {MAX_INLINE_FILE_BYTES} bytes",
            bytes.len()
        ));
    }
    let file = InlineFile {
        marker: FileMarker {
            name,
            media_type,
            size_bytes: bytes.len() as u64,
            sha256: content_hash(bytes),
        },
        data: base64::engine::general_purpose::STANDARD.encode(bytes),
    };
    if !file.is_well_formed() {
        return Err(UNUSABLE.into());
    }
    mutation.inline_write = Some(InlineWrite::Put(file));
    Ok(())
}

pub(super) async fn read_original(
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
) -> Result<Vec<u8>, String> {
    if let Some((_, bytes)) = store
        .record_file_owned_bytes(schema, key)
        .await
        .map_err(|error| error.to_string())?
    {
        return Ok(bytes);
    }
    let local = store
        .record_file_local_path(schema, key)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(file) = local.filter(|file| file.intact) {
        return std::fs::read(&file.path).map_err(|error| error.to_string());
    }
    Err("the original is not on this node".into())
}

pub(super) async fn read_inline(
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
) -> Result<Option<Vec<u8>>, String> {
    let Some(file) = store
        .record_inline_file(schema, key)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    base64::engine::general_purpose::STANDARD
        .decode(file.data)
        .map(Some)
        .map_err(|_| "the inline file is not valid".to_owned())
}

fn stage(home: &Path, bytes: &[u8]) -> Result<TempFile, String> {
    let path = std::env::temp_dir().join(format!("lastdb-orig-{}", uuid::Uuid::new_v4()));
    let file = TempFile(path);
    let mut staged = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&file.0)
        .map_err(|_| UNUSABLE.to_owned())?;
    staged.write_all(bytes).map_err(|_| UNUSABLE.to_owned())?;
    let real = std::fs::canonicalize(&file.0).map_err(|_| UNUSABLE.to_owned())?;
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    if real.starts_with(&home) {
        return Err(UNUSABLE.into());
    }
    Ok(file)
}
