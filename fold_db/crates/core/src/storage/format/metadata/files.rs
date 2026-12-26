//! Record file row encryption and file retirement planning without metadata disk I/O.

use super::schema_inv;
use crate::crypto::envelope::{decrypt_envelope, ENVELOPE_VERSION, NONCE_SIZE, TAG_SIZE};
use crate::error::FoldDbError;
use crate::schema::types::{FileWrite, FileWriteIssuer, SchemaError, SealedChunkedFile};
use crate::storage::current_keys::families::record_file_path;
use crate::storage::format::RecordAddress;
use crate::storage::local_file_ref::{SidecarAddition, SidecarOp, SidecarPlan};
use crate::storage::KvMutation;
use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use lastdb_model::hex::{hex_decode_array, sha256_hex};
use lastdb_model::record_value::{FileMarker, StoredRecord};
use lastdb_model::storage_policy::native_write::LOCAL_FILE_INPUT_MEMORY_BYTES;
use std::collections::BTreeSet;
use std::sync::Arc;
use zeroize::{Zeroize, Zeroizing};

use crate::storage::MAX_RECORD_FILE_BYTES;

const _: () = assert!(
    MAX_RECORD_FILE_BYTES as usize + 1 + NONCE_SIZE + TAG_SIZE
        == laststore::disk_run::MAX_RUN_VALUE_BYTES
);

pub(in crate::storage::format) struct FileChange {
    pub(in crate::storage::format) address: RecordAddress,
    pub(in crate::storage::format) before: Option<Arc<StoredRecord>>,
    pub(in crate::storage::format) after: Arc<StoredRecord>,
    pub(in crate::storage::format) write: Option<FileWrite>,
}

#[derive(Default)]
struct StagedFiles {
    cas_puts: Vec<KvMutation>,
    retired: BTreeSet<String>,
    sidecar: SidecarPlan,
}

type EncodedFilesOut = (Vec<KvMutation>, Vec<Vec<u8>>, SidecarPlan);

fn crypto_err(detail: impl std::fmt::Display) -> FoldDbError {
    FoldDbError::SecurityError(format!("record file encryption: {detail}"))
}

fn file_key(
    content_key: &[u8; 32],
    sha256: &str,
) -> Result<(Zeroizing<[u8; 32]>, [u8; NONCE_SIZE]), FoldDbError> {
    let hash = hex_decode_array::<32>(sha256)
        .ok_or_else(|| crypto_err("the file hash is not 64 hex digits"))?;
    // The blob key: `derive(read key, "key.blob", SHA-256(plain file))`; the nonce: the first
    // 12 bytes of `derive(blob key, "key.blob-nonce", empty)`.
    let key = unified_crypto::derive(content_key, disk_format::crypto::KEY_BLOB, &hash);
    let nonce_bytes = unified_crypto::derive(&key[..], disk_format::crypto::KEY_BLOB_NONCE, &[]);
    let nonce: [u8; NONCE_SIZE] = nonce_bytes[..NONCE_SIZE]
        .try_into()
        .map_err(|_| crypto_err("nonce length"))?;
    Ok((key, nonce))
}

pub(crate) fn seal_row(
    content_key: &[u8; 32],
    plain: &[u8],
) -> Result<(String, Vec<u8>), FoldDbError> {
    if plain.len() as u64 > LOCAL_FILE_INPUT_MEMORY_BYTES {
        let detail = "local file input exceeds native pending memory allowance".into();
        return Err(FoldDbError::Schema(SchemaError::WriteResourceLimit {
            detail,
        }));
    }
    let sha256 = sha256_hex(plain);
    let (key, nonce) = file_key(content_key, &sha256)?;
    let cipher = Aes256Gcm::new_from_slice(key.as_slice()).map_err(crypto_err)?;
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce), plain)
        .map_err(crypto_err)?;
    Ok((
        sha256,
        [&[ENVELOPE_VERSION][..], &nonce, &ciphertext].concat(),
    ))
}

fn verify_row_key(
    content_key: &[u8; 32],
    marker: &FileMarker,
    row: &[u8],
) -> Result<Zeroizing<[u8; 32]>, SchemaError> {
    let bad = || schema_inv("record file row differs from its format or marker");
    let expected = marker
        .size_bytes
        .checked_add((1 + NONCE_SIZE + TAG_SIZE) as u64);
    if !marker.has_valid_hash()
        || marker.size_bytes > LOCAL_FILE_INPUT_MEMORY_BYTES
        || expected != Some(row.len() as u64)
        || row.first() != Some(&ENVELOPE_VERSION)
    {
        return Err(bad());
    }
    let (key, nonce) = file_key(content_key, &marker.sha256).map_err(|_| bad())?;
    (row.get(1..1 + NONCE_SIZE) == Some(nonce.as_slice()))
        .then_some(key)
        .ok_or_else(bad)
}

pub(crate) fn require_row(
    content_key: &[u8; 32],
    marker: &FileMarker,
    row: &[u8],
) -> Result<(), SchemaError> {
    verify_row_key(content_key, marker, row).map(|_| ())
}

pub(crate) fn decrypt_file_row(
    content_key: &[u8; 32],
    marker: &FileMarker,
    row: &[u8],
) -> Result<Vec<u8>, FoldDbError> {
    let mismatch = || FoldDbError::SecurityError("record file differs from its marker".into());
    let key = verify_row_key(content_key, marker, row).map_err(|_| mismatch())?;
    let mut plain = decrypt_envelope(&key, row).map_err(crypto_err)?;
    if plain.len() as u64 == marker.size_bytes && sha256_hex(&plain) == marker.sha256 {
        Ok(plain)
    } else {
        plain.zeroize();
        Err(mismatch())
    }
}

pub(in crate::storage::format) fn encode_files(
    issuer: &FileWriteIssuer,
    content_key: &[u8; 32],
    changes: Vec<FileChange>,
) -> Result<EncodedFilesOut, SchemaError> {
    if changes.is_empty() {
        return Ok((Vec::new(), Vec::new(), SidecarPlan::default()));
    }
    let mut staged = StagedFiles::default();
    for change in changes {
        encode_file_change(change, issuer, content_key, &mut staged)?;
    }
    let retired = staged.retired.into_iter().map(String::into_bytes).collect();
    Ok((staged.cas_puts, retired, staged.sidecar))
}

fn validate_retained_file(
    change: &FileChange,
    issuer: &FileWriteIssuer,
) -> Result<(), SchemaError> {
    let before = change.before.as_deref();
    if let Some(FileWrite::Deferred(file)) = &change.write {
        let mut expected = before
            .and_then(|r| r.file.clone())
            .ok_or_else(|| schema_inv("repair needs an existing attachment"))?;
        expected.missing = false;
        return (issuer.admit_deferred(file)
            && file.marker() == &expected
            && change.after.file.as_ref() == Some(&expected))
        .then_some(())
        .ok_or_else(|| schema_inv("repair changed the file identity"));
    }
    if matches!(change.write, Some(FileWrite::Missing)) {
        let mut marker = before
            .and_then(|r| r.file.clone())
            .ok_or_else(|| schema_inv("missing update needs a file"))?;
        marker.missing = true;
        return (change.after.file.as_ref() == Some(&marker))
            .then_some(())
            .ok_or_else(|| schema_inv("missing update changed the file identity"));
    }
    (before.and_then(|record| record.file.as_ref()) == change.after.file.as_ref())
        .then_some(())
        .ok_or_else(|| schema_inv("a retained file version has a different marker"))
}

fn encode_file_change(
    change: FileChange,
    issuer: &FileWriteIssuer,
    content_key: &[u8; 32],
    staged: &mut StagedFiles,
) -> Result<(), SchemaError> {
    let record_key = change.address.as_str();
    let before = change.before.as_deref();
    let prev = before.and_then(|record| record.file_version.as_ref());
    let next = change.after.file_version.as_ref();
    if prev == next {
        return validate_retained_file(&change, issuer);
    }
    if let Some(version) = prev {
        let path = record_file_path(record_key, version)?;
        retire_file_paths(staged, &path, before.and_then(|r| r.file_chunks.as_ref()));
        // A peer may have repaired the same file. Use its fresh version
        // and signed position for cloud lookup. Only an identical marker
        // can carry the local path over to that new version.
        if let (Some(next), Some(old), Some(FileWrite::Deferred(file))) =
            (next, before.and_then(|r| r.file.as_ref()), &change.write)
        {
            let mut expected = old.clone();
            expected.missing = false;
            if file.marker() == &expected {
                staged.sidecar.ops.push(SidecarOp::Inherit {
                    from: path.clone(),
                    to: record_file_path(record_key, next)?,
                    sha256: expected.sha256,
                    size_bytes: expected.size_bytes,
                });
            }
        }
        staged.sidecar.ops.push(SidecarOp::Remove(path));
    }
    let Some(version) = next else { return Ok(()) };
    let path = record_file_path(record_key, version)?;
    staged.retired.remove(&path);
    let marker = change
        .after
        .file
        .as_ref()
        .ok_or_else(|| schema_inv("file row requires its marker"))?;
    match change.write {
        Some(FileWrite::Put(file)) if file.marker() == marker => {
            let row = issuer
                .admit(file)
                .ok_or_else(|| schema_inv("foreign file payload"))?;
            require_row(content_key, marker, &row)?;
            staged
                .cas_puts
                .push(KvMutation::put(path.into_bytes(), row));
            Ok(())
        }
        Some(FileWrite::Put(_)) => Err(schema_inv("file payload differs from its record marker")),
        Some(FileWrite::Chunks(file)) if file.marker() == marker => stage_chunked_puts(
            issuer,
            content_key,
            change.after.file_chunks.as_ref(),
            marker,
            &path,
            file,
            staged,
        ),
        Some(FileWrite::Chunks(_)) => Err(schema_inv(
            "chunked file payload differs from its record marker",
        )),
        Some(FileWrite::LocalPath(local)) if local.marker() == marker => {
            let local_path = issuer
                .admit_local(&local)
                .ok_or_else(|| schema_inv("foreign local file ref"))?;
            staged.sidecar.ops.push(SidecarOp::Add(SidecarAddition {
                cas_key: path,
                path: local_path.to_path_buf(),
                sha256: marker.sha256.clone(),
                size_bytes: marker.size_bytes,
            }));
            Ok(())
        }
        Some(FileWrite::LocalPath(_)) => Err(schema_inv("local file ref differs from marker")),
        Some(FileWrite::Deferred(file)) => {
            // The record and replay winner are durable in this transaction.
            // Retire the old version above without creating a native file row.
            if !issuer.admit_deferred(&file) || file.marker() != marker {
                return Err(schema_inv("foreign or mismatched deferred file reference"));
            }
            Ok(())
        }
        // Recovery from a snapshot can install a missing marker with no prior local version.
        Some(FileWrite::Missing) if marker.missing => Ok(()),
        Some(FileWrite::Missing | FileWrite::Clear) | None => {
            Err(schema_inv("selected file needs payload or local ref"))
        }
    }
}

fn stage_chunked_puts(
    issuer: &FileWriteIssuer,
    content_key: &[u8; 32],
    after_chunks: Option<&lastdb_model::record_value::FileChunks>,
    marker: &FileMarker,
    path: &str,
    file: SealedChunkedFile,
    staged: &mut StagedFiles,
) -> Result<(), SchemaError> {
    let (map, rows) = issuer
        .admit_chunks(file)
        .ok_or_else(|| schema_inv("foreign chunked file payload"))?;
    if after_chunks != Some(&map)
        || !map.is_well_formed(marker.size_bytes)
        || rows.len() != map.chunks.len()
    {
        return Err(schema_inv("chunked file payload differs from its record"));
    }
    for (index, (expected, row)) in map.chunks.iter().zip(rows).enumerate() {
        let chunk_marker = FileMarker {
            missing: false,
            name: None,
            media_type: None,
            size_bytes: expected.size_bytes,
            sha256: expected.sha256.clone(),
        };
        require_row(content_key, &chunk_marker, &row)?;
        let chunk_path = crate::storage::file_chunks::chunk_path(path, index as u32);
        staged
            .cas_puts
            .push(KvMutation::put(chunk_path.into_bytes(), row));
    }
    Ok(())
}

fn retire_file_paths(
    staged: &mut StagedFiles,
    base: &str,
    chunks: Option<&lastdb_model::record_value::FileChunks>,
) {
    if let Some(map) = chunks {
        for index in 0..map.chunks.len() {
            staged
                .retired
                .insert(crate::storage::file_chunks::chunk_path(base, index as u32));
        }
    } else {
        staged.retired.insert(base.to_owned());
    }
}
