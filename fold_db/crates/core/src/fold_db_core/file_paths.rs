//! Where a record's file is on this machine, for callers that take a path and not bytes.

use std::path::PathBuf;

use lastdb_model::record_value::{FileMarker, InlineFile};

use super::FoldDB;
use crate::error::FoldDbError;
use crate::schema::types::{KeyValue, SchemaError};
use crate::storage::current_keys::families::record_file_path;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget, FILE_SLOT};

/// The exact file version of a record. Its storage address is local to this
/// store, while the file slot's winning signed write is stable across devices.
#[derive(PartialEq, Eq)]
pub struct RecordFileView {
    pub path: String,
    pub marker: FileMarker,
    pub position: Option<ReplayStamp>,
    /// A newer signed upload is bound to the same logical file version.
    pub repaired: bool,
    /// Only a candidate. Consumers must verify the bytes before use.
    pub linked: Option<PathBuf>,
}

/// The path LastDB holds for a record's file, and whether the file is still
/// there at the size it had when the record was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalRecordFile {
    pub path: PathBuf,
    pub intact: bool,
}

impl FoldDB {
    /// Read the marker, file version and replay stamp together. A later field
    /// edit can have a different winner from the file on the same record.
    pub async fn record_file_view(
        &self,
        schema_name: &str,
        key: &KeyValue,
    ) -> Result<Option<RecordFileView>, FoldDbError> {
        transaction::scope(self.db_ops.native_runtime(), async {
            let (rk, record) = self.read_file_record(schema_name, key).await?;
            let Some((marker, version)) = record
                .as_ref()
                .and_then(|r| r.file.as_ref().zip(r.file_version.as_ref()))
            else {
                return Ok(None);
            };
            let path = record_file_path(&rk, version)?;
            let slot = self
                .db_ops
                .metadata()
                .replay_slot_winner(ReplayTarget::Record(&rk), FILE_SLOT)
                .await?;
            let repaired = slot.as_ref().is_some_and(ReplayStamp::has_repair_source);
            let position = slot
                .map(|s| s.file_source())
                .transpose()
                .map_err(SchemaError::InvalidData)?;
            let linked = crate::storage::local_file_ref::referenced_path(
                &self.db_ops.native_runtime(),
                &path,
                marker,
            )?
            .map(|(path, _)| path);
            Ok(Some(RecordFileView {
                path,
                marker: marker.clone(),
                position,
                repaired,
                linked,
            }))
        })
        .await
    }

    /// The local file a record refers to. `None` when the record has no file,
    /// or holds its file as bytes in the home and not as a reference.
    pub async fn record_file_local_path(
        &self,
        schema_name: &str,
        key: &KeyValue,
    ) -> Result<Option<LocalRecordFile>, FoldDbError> {
        self.db_ops
            .read_scope()
            .await?
            .run_result(async {
                let (rk, record) = self.read_file_record(schema_name, key).await?;
                let Some((marker, ver)) = record
                    .as_ref()
                    .and_then(|r| r.file.as_ref().zip(r.file_version.as_ref()))
                else {
                    return Ok(None);
                };
                let found = crate::storage::local_file_ref::referenced_path(
                    &self.db_ops.native_runtime(),
                    &record_file_path(&rk, ver)?,
                    marker,
                )?;
                Ok(found.map(|(path, intact)| LocalRecordFile { path, intact }))
            })
            .await
    }

    /// Bytes LastDB holds for a record's file. `None` when the record has no
    /// file, names a local reference, or does not hold the bytes in its home.
    pub async fn record_file_owned_bytes(
        &self,
        schema_name: &str,
        key: &KeyValue,
    ) -> Result<Option<(FileMarker, Vec<u8>)>, FoldDbError> {
        self.db_ops
            .read_scope()
            .await?
            .run_result(async {
                let (rk, record) = self.read_file_record(schema_name, key).await?;
                let Some((marker, ver)) = record
                    .as_ref()
                    .and_then(|r| r.file.as_ref().zip(r.file_version.as_ref()))
                else {
                    return Ok(None);
                };
                let referenced = crate::storage::local_file_ref::referenced_path(
                    &self.db_ops.native_runtime(),
                    &record_file_path(&rk, ver)?,
                    marker,
                )?;
                if referenced.is_some() {
                    return Ok(None);
                }
                let chunks = record.as_ref().and_then(|r| r.file_chunks.clone());
                let bytes = self
                    .db_ops
                    .records()
                    .format
                    .open_owned_record_file(&rk, ver, marker, chunks.as_ref())
                    .await?;
                Ok(bytes.map(|bytes| (marker.clone(), bytes)))
            })
            .await
    }

    /// Inline file stored beside a record. `None` when the record has no inline file.
    pub async fn record_inline_file(
        &self,
        schema_name: &str,
        key: &KeyValue,
    ) -> Result<Option<InlineFile>, FoldDbError> {
        self.db_ops
            .read_scope()
            .await?
            .run_result(async {
                let (rk, record) = self.read_file_record(schema_name, key).await?;
                let Some(marker) = record.as_ref().and_then(|r| r.inline_file.as_ref()) else {
                    return Ok(None);
                };
                let file = self
                    .db_ops
                    .records()
                    .format
                    .open_inline_file(&rk, marker)
                    .await?
                    .ok_or_else(|| {
                        FoldDbError::Schema(SchemaError::InvalidData(
                            "inline file row is missing for record".into(),
                        ))
                    })?;
                Ok(Some(file))
            })
            .await
    }
}

mod stream;
