//! The signed manifest lists file objects for retention. Only a database
//! reader can open their mapping to file-store rows and log positions.

use fold_db::crypto::unified::{log_seal_bound, open, seal};
use fold_db::storage::disk_pack::snapshot::{seal_file_row, FileStoreBuilder};
use mutation_log::{DatabaseId, NodeKey, StreamId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use zeroize::Zeroizing;

use super::snapshot_manifest::{FileEntry, Manifest, MANIFEST_LIMIT};
use crate::log_sync::relay::RelayClient;

pub(super) const VERSION: u32 = relay_protocol::ATTACHMENT_MANIFEST_VERSION;
pub(super) const MAX_BYTES: u64 =
    fold_db::storage::MAX_RECORD_FILE_BYTES + disk_format::versions::ENVELOPE_OVERHEAD;
pub(super) const PATH: &str = "attachments/index";
pub(super) const PREFIX: &str = "attachments/data/";
const INVALID: &str = "the snapshot attachment references are inconsistent";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    pub(super) signer: String,
    pub(super) stream: String,
    pub(super) seq: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    pub(super) blob_id: String,
    pub(super) bytes: u64,
    /// Basename shared by the uploader, the object store and joining devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) file_name: Option<String>,
    /// Absent for a pre-sync file whose encrypted native row was uploaded once.
    pub(super) position: Option<Position>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Row {
    pub(super) path: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(super) sealed_sha256: String,
    /// Linked and deferred versions never had a native row. Bind them to
    /// the signed record's content digest inside the encrypted index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) content_sha256: Option<String>,
    pub(super) source: Source,
}

pub(super) fn digest(bytes: &[u8]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(bytes))
}

pub(super) fn binding(db: &str) -> Vec<u8> {
    format!("lastdb/snapshot/attachments/v2/{db}").into_bytes()
}

pub(super) fn position_data(db: &str, position: &Position) -> Result<Vec<u8>, String> {
    if position.seq == 0 {
        return Err(INVALID.into());
    }
    let database = DatabaseId::from_hex(db).map_err(|_| INVALID)?;
    let writer = NodeKey::from_hex(&position.signer).map_err(|_| INVALID)?;
    let stream = StreamId::from_hex(&position.stream).map_err(|_| INVALID)?;
    Ok(log_seal_bound(
        database.as_bytes(),
        writer.as_bytes(),
        stream.as_bytes(),
        position.seq,
    ))
}

/// Open a requested file in memory. Never write a second encrypted copy
/// simply to read a signed attachment from a record.
pub(super) fn open_plain(
    db: &str,
    key: &[u8; 32],
    row: &Row,
    bytes: &[u8],
    marker: &fold_db::record_value::FileMarker,
) -> Result<Vec<u8>, String> {
    if bytes.len() as u64 != row.source.bytes
        || row.source.bytes > MAX_BYTES
        || digest(bytes) != row.source.blob_id
    {
        return Err(INVALID.into());
    }
    if let Some(position) = &row.source.position {
        let bound = position_data(db, position)?;
        let mut plain = Zeroizing::new(open(key, &bound, bytes).map_err(|_| INVALID)?);
        if row
            .content_sha256
            .as_ref()
            .is_some_and(|s| s != &marker.sha256)
            || plain.len() as u64 != marker.size_bytes
            || digest(&plain) != marker.sha256
        {
            return Err(INVALID.into());
        }
        Ok(std::mem::take(&mut *plain))
    } else {
        if row.source.blob_id != row.sealed_sha256 {
            return Err(INVALID.into());
        }
        fold_db::storage::disk_pack::snapshot::open_file_row(key, marker, bytes)
    }
}

/// Re-create the exact encrypted native value before accepting it for a record.
pub(super) fn open_row(
    db: &str,
    key: &[u8; 32],
    row: &Row,
    bytes: &[u8],
) -> Result<Vec<u8>, String> {
    if bytes.len() as u64 != row.source.bytes
        || row.source.bytes > MAX_BYTES
        || digest(bytes) != row.source.blob_id
    {
        return Err(INVALID.into());
    }
    let sealed = if let Some(position) = &row.source.position {
        let bound = position_data(db, position)?;
        let plain = Zeroizing::new(open(key, &bound, bytes).map_err(|_| INVALID)?);
        if row
            .content_sha256
            .as_ref()
            .is_some_and(|s| *s != digest(&plain))
        {
            return Err(INVALID.into());
        }
        seal_file_row(key, &plain)?
    } else {
        bytes.to_vec()
    };
    if row.content_sha256.is_none() && digest(&sealed) != row.sealed_sha256 {
        return Err(INVALID.into());
    }
    Ok(sealed)
}

fn references<'a>(db: &str, rows: &'a [Row]) -> Result<BTreeMap<&'a str, &'a Row>, String> {
    let mut result = BTreeMap::new();
    let mut previous = None;
    for row in rows {
        let source = &row.source;
        let valid_digest = match &row.content_sha256 {
            Some(sha) => {
                row.sealed_sha256.is_empty()
                    && source.position.is_some()
                    && relay_protocol::is_hex64(sha)
            }
            None => mutation_log::Hex32::from_hex(&row.sealed_sha256).is_ok(),
        };
        if !valid_digest
            || !FileStoreBuilder::supports_path(&row.path)
            || previous.is_some_and(|p: &str| p >= row.path.as_str())
            || !(disk_format::versions::ENVELOPE_OVERHEAD..=MAX_BYTES).contains(&source.bytes)
            || mutation_log::Hex32::from_hex(&source.blob_id).is_err()
            || source
                .file_name
                .as_deref()
                .is_some_and(|name| !relay_protocol::is_hex64(name))
        {
            return Err(INVALID.into());
        }
        previous = Some(row.path.as_str());
        if let Some(position) = &source.position {
            position_data(db, position)?;
        } else if row.sealed_sha256 != source.blob_id {
            return Err(INVALID.into());
        }
        // Reused content must reconstruct exactly the same value at every path.
        if result
            .insert(source.blob_id.as_str(), row)
            .is_some_and(|other| {
                other.source != row.source
                    || other.sealed_sha256 != row.sealed_sha256
                    || other.content_sha256 != row.content_sha256
            })
        {
            return Err(INVALID.into());
        }
    }
    Ok(result)
}

fn index_entry(list: &Manifest) -> Result<&FileEntry, String> {
    let entry = list.files.iter().find(|e| e.path == PATH).ok_or(INVALID)?;
    if list.version != VERSION || entry.bytes == 0 || entry.bytes > MANIFEST_LIMIT {
        return Err(INVALID.into());
    }
    Ok(entry)
}

/// Missing bytes allow a publisher to rebuild the index. Readers and cleanup
/// must instead require the authenticated copy named by the snapshot.
pub(super) async fn load(
    client: &RelayClient,
    db: &str,
    key: &[u8; 32],
    list: &Manifest,
) -> Result<Option<(Vec<Row>, Vec<u8>)>, String> {
    let entry = index_entry(list)?;
    let Some(bytes) = client
        .snapshot_object(db, &entry.blob_id, entry.bytes)
        .await?
    else {
        return Ok(None);
    };
    let rows = verify(db, key, list, &bytes)?;
    Ok(Some((rows, bytes)))
}

/// Check downloaded or locally staged bytes against the exact manifest before
/// trusting any reference, including the set of objects retained after trim.
pub(super) fn verify(
    db: &str,
    key: &[u8; 32],
    list: &Manifest,
    bytes: &[u8],
) -> Result<Vec<Row>, String> {
    let entry = index_entry(list)?;
    if bytes.len() as u64 != entry.bytes || digest(bytes) != entry.blob_id {
        return Err(INVALID.into());
    }
    let plain = Zeroizing::new(open(key, &binding(db), bytes).map_err(|_| INVALID)?);
    let rows: Vec<Row> = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    let mut expected = references(db, &rows)?;
    for item in list.files.iter().filter(|e| e.path.starts_with(PREFIX)) {
        if expected
            .remove(item.blob_id.as_str())
            .map(|r| r.source.bytes)
            != Some(item.bytes)
        {
            return Err(INVALID.into());
        }
    }
    if !expected.is_empty() {
        return Err(INVALID.into());
    }
    Ok(rows)
}

pub(super) async fn read(
    client: &RelayClient,
    db: &str,
    key: &[u8; 32],
    list: &Manifest,
) -> Result<Vec<Row>, String> {
    Ok(load(client, db, key, list)
        .await?
        .ok_or("the snapshot attachment index is missing")?
        .0)
}

pub(super) fn include(
    db: &str,
    key: &[u8; 32],
    rows: &[Row],
    prior: (Vec<Row>, Vec<u8>),
    files: &mut Vec<FileEntry>,
) -> Result<Vec<u8>, String> {
    let objects = references(db, rows)?;
    let bytes = if !prior.1.is_empty() && prior.0 == rows {
        prior.1
    } else {
        let plain = Zeroizing::new(serde_json::to_vec(rows).map_err(|_| INVALID)?);
        seal(key, &binding(db), &plain).map_err(|_| INVALID)?
    };
    if bytes.len() as u64 > MANIFEST_LIMIT {
        return Err("attachment index exceeds the snapshot size limit".into());
    }
    files.push(FileEntry {
        path: PATH.into(),
        blob_id: digest(&bytes),
        bytes: bytes.len() as u64,
    });
    for (n, (blob_id, row)) in objects.into_iter().enumerate() {
        files.push(FileEntry {
            path: format!("{PREFIX}{n:08x}"),
            blob_id: blob_id.to_owned(),
            bytes: row.source.bytes,
        });
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(bytes)
}
