//! Original bytes and a thumbnail for one record.
//!
//! An original is sealed into the store as owned bytes before the write
//! returns. The writing node can read it back without a temporary file. A
//! thumbnail is an inline file of at most [`MAX_INLINE_FILE_BYTES`].

use base64::Engine;
use fold_db::fold_db_core::FoldDB;
use fold_db::record_value::{FileMarker, InlineFile, InlineWrite, MAX_INLINE_FILE_BYTES};
use fold_db::schema::types::{FileWrite, KeyValue, Mutation};
use sha2::{Digest, Sha256};

pub(super) fn content_hash(bytes: &[u8]) -> String {
    fold_db::hex::hex_lower(Sha256::digest(bytes))
}

/// Seal `bytes` as the record's original. The sealed row is committed with
/// the mutation, so the bytes stay after this call returns.
///
/// # Errors
///
/// The bytes are over the record-file limit, or they cannot be sealed.
pub(super) fn attach_original(
    store: &FoldDB,
    mutation: &mut Mutation,
    name: Option<String>,
    media_type: Option<String>,
    bytes: &[u8],
) -> Result<(), String> {
    let limit = fold_db::storage::MAX_RECORD_FILE_BYTES;
    if bytes.len() as u64 > limit {
        return Err(format!(
            "the file is {} bytes; a record file holds at most {limit} bytes",
            bytes.len()
        ));
    }
    let write = store
        .db_ops()
        .records()
        .seal_record_file(bytes, name, media_type)
        .map_err(|error| error.to_string())?;
    let FileWrite::Put(sealed) = &write else {
        return Err("a sealed file is owned bytes".into());
    };
    mutation.file = Some(sealed.marker().clone());
    mutation.file_write = Some(write);
    Ok(())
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
            missing: false,
            name,
            media_type,
            size_bytes: bytes.len() as u64,
            sha256: content_hash(bytes),
        },
        data: base64::engine::general_purpose::STANDARD.encode(bytes),
    };
    if !file.is_well_formed() {
        return Err("the inline file is not valid".into());
    }
    mutation.inline_write = Some(InlineWrite::Put(file));
    Ok(())
}

pub(super) async fn read_original(
    host: &crate::host::Host,
    database_id: &str,
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
) -> Result<Vec<u8>, String> {
    if let Some((_, bytes, _)) =
        crate::log_sync::read_attachment(host, database_id, store, schema, key, None, true).await?
    {
        return Ok(bytes);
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
