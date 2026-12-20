//! Format-driven record access, file sealing/reading, staging, and schema release.

mod encode;
mod key_work;

pub(crate) use key_work::{KeyWork, WorkPhase};

pub(crate) use super::metadata::decrypt_file_row;
pub(crate) use super::schemas::{
    alternate_release_family, applied_deletes, release_families, ReleaseFamily, ReleaseKind,
};
pub(crate) use super::{alternate_bounds, AlternateAddress, RecordAddress};
pub use super::{AlternateEntry, RecordDeleteLedgerEntry, MAX_ALTERNATE_ENTRIES};

use super::metadata::{encode_files, seal_row, Metadata};
use super::{
    read::ReadStore, CAS_COLLECTION, DELETE_AUDIT_FAMILY, MAIN_NAMESPACE, METADATA_NAMESPACE,
    SCHEMA_RELEASE_ROWS,
};
use crate::error::FoldDbError;
use crate::schema::types::{
    FileWrite, FileWriteIssuer, KeyValue, LocalFileReference, MutationType, Schema, SchemaError,
};
use crate::storage::current_keys::families::record_file_path;
use crate::storage::disk_pack::{run_blocking, transaction, PackKvStore, PackRuntime};
use crate::storage::error::StorageResult;
use crate::storage::{local_file_ref, KvMutation, StorageError};
use lastdb_model::kind_partition::anchored;
use lastdb_model::portable_mutation::{Position, Stamp};
use lastdb_model::record_space::RECORD_PREFIX;
use lastdb_model::record_value::{FileMarker, InlineFile, InlineWrite, StoredRecord};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

fn inv(msg: impl Into<String>) -> SchemaError {
    SchemaError::InvalidData(msg.into())
}

fn marker(
    name: Option<String>,
    media_type: Option<String>,
    size_bytes: u64,
    sha256: String,
) -> FileMarker {
    FileMarker {
        missing: false,
        name,
        media_type,
        size_bytes,
        sha256,
    }
}

pub(crate) struct RecordChange {
    pub key: RecordAddress,
    pub before: Option<Arc<StoredRecord>>,
    pub after: StoredRecord,
    pub file_write: Option<FileWrite>,
    pub inline_write: Option<InlineWrite>,
}

pub(crate) struct RecordFormat {
    pub(in crate::storage) main: PackKvStore,
    pub(in crate::storage) runtime: Arc<PackRuntime>,
    pub(in crate::storage) content_key: zeroize::Zeroizing<[u8; 32]>,
    pub(in crate::storage) issuer: FileWriteIssuer,
}

impl RecordFormat {
    fn cas(&self) -> PackKvStore {
        self.runtime.open_store(CAS_COLLECTION)
    }

    pub(crate) fn reader(&self) -> ReadStore {
        self.main.clone()
    }

    pub(crate) fn metadata_reader(&self) -> ReadStore {
        self.runtime.open_store(METADATA_NAMESPACE)
    }

    pub(crate) fn saved_replay_prefix(&self, schema_name: &str) -> String {
        super::metadata::saved_fields_schema_prefix(schema_name)
    }

    pub(crate) fn runtime(&self) -> Arc<PackRuntime> {
        Arc::clone(&self.runtime)
    }

    pub(crate) fn content_key(&self) -> &[u8; 32] {
        &self.content_key
    }

    pub(crate) fn admit_local<'a>(&self, file: &'a LocalFileReference) -> Option<&'a Path> {
        self.issuer.admit_local(file)
    }

    pub(crate) async fn applied_deletes(
        &self,
        keys: &[&RecordAddress],
    ) -> StorageResult<Vec<Option<Stamp>>> {
        let requests = keys
            .iter()
            .map(|key| format!("ad:{}", key.as_str()).into_bytes())
            .collect();
        let rows = self.main.get_many(requests).await?;
        if rows.len() != keys.len() {
            return Err(applied_deletes::inv("incomplete applied-delete read"));
        }
        rows.iter()
            .map(|row| row.as_deref().map(applied_deletes::decode).transpose())
            .collect()
    }

    pub(crate) fn seal_record_file(
        &self,
        plain: &[u8],
        name: Option<String>,
        media_type: Option<String>,
    ) -> Result<FileWrite, FoldDbError> {
        let (sha256, row) = seal_row(&self.content_key, plain)?;
        let file_marker = marker(name, media_type, plain.len() as u64, sha256);
        Ok(self.issuer.issue(file_marker, row))
    }

    pub(crate) fn defer_replay_file(
        &self,
        marker: &FileMarker,
        stamp: &super::metadata::ReplayStamp,
    ) -> FileWrite {
        self.issuer.issue_deferred(marker.clone(), stamp)
    }

    pub(crate) fn admits_deferred(&self, write: &FileWrite) -> bool {
        crate::storage::disk_backup::accepted::is_replaying(&self.runtime)
            && matches!(write, FileWrite::Deferred(file) if self.issuer.admit_deferred(file))
    }

    pub(crate) async fn reference_local_file(
        &self,
        path: &Path,
        name: Option<String>,
        media_type: Option<String>,
    ) -> Result<FileWrite, FoldDbError> {
        let (runtime, owned_path) = (Arc::clone(&self.runtime), path.to_path_buf());
        let (canonical, file_name, size, sha) =
            run_blocking(move || local_file_ref::describe(&runtime, &owned_path)).await?;
        let file_marker = marker(name.or(file_name), media_type, size, sha);
        file_marker
            .has_valid_hash()
            .then(|| self.issuer.issue_local(file_marker, canonical))
            .ok_or_else(|| FoldDbError::Schema(inv("local file hash is not 64 hex digits")))
    }

    /// Bytes this node sealed for the file. A local reference is not opened.
    pub(crate) async fn open_owned_record_file(
        &self,
        key: &str,
        version: &Position,
        file_marker: &FileMarker,
    ) -> Result<Option<Vec<u8>>, FoldDbError> {
        let path = record_file_path(key, version)?;
        let Some(row) = self.cas().get(path.as_bytes()).await? else {
            return Ok(None);
        };
        decrypt_file_row(&self.content_key, file_marker, &row).map(Some)
    }

    /// Inline file stored beside one record, verified against its record marker.
    pub(crate) async fn open_inline_file(
        &self,
        key: &str,
        expected: &FileMarker,
    ) -> Result<Option<InlineFile>, FoldDbError> {
        let row_key = super::inline_files::address(key);
        let Some(bytes) = self.main.get(row_key.as_bytes()).await? else {
            return Ok(None);
        };
        let file = lastdb_model::record_value::decode_inline_file(&bytes)
            .map_err(|e| FoldDbError::Schema(inv(format!("corrupt inline file: {e}"))))?;
        if file.marker != *expected {
            return Err(FoldDbError::Schema(inv(
                "inline file differs from its record marker",
            )));
        }
        Ok(Some(file))
    }

    pub(crate) async fn record_delete_audit(
        &self,
        entry: RecordDeleteLedgerEntry,
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        let ts = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0).max(0);
        let id = format!("{ts:020}:{}", uuid::Uuid::new_v4());
        let key = anchored(DELETE_AUDIT_FAMILY, &id);
        let bytes = serde_json::to_vec(&entry)
            .map_err(|e| StorageError::SerializationError(e.to_string()))?;
        self.main
            .batch_mutate(vec![KvMutation::put(key, bytes)])
            .await
            .map_err(|e| inv(format!("stage erase audit: {e}")))
    }

    pub(crate) async fn active_record_replay_slots(
        &self,
        file_required: bool,
    ) -> Result<Vec<&'static str>, SchemaError> {
        Metadata::active_record_replay_slots(&self.runtime, file_required).await
    }

    pub(crate) async fn release_schema_batch(
        &self,
        keys: Vec<Vec<u8>>,
        family: &ReleaseFamily,
        replay_slots: &[&'static str],
    ) -> Result<u64, SchemaError> {
        self.require_scope()?;
        if keys.len() > SCHEMA_RELEASE_ROWS {
            return Err(inv("schema release exceeds its row bound"));
        }
        for key in &keys {
            if !key.starts_with(family.prefix.as_bytes()) {
                return Err(inv("schema release key has a different owner or family"));
            }
            crate::storage::current_keys::validate(MAIN_NAMESPACE, key)?;
        }
        let stored = self.main.get_many(keys.clone()).await?;
        if stored.len() != keys.len() {
            return Err(inv("schema release read batch is incomplete"));
        }
        let batch = collect_released_rows(keys, stored, family.kind)?;
        if batch.deletes.is_empty() {
            return Ok(0);
        }
        let count = batch.deletes.len() as u64;
        self.main.batch_mutate(batch.deletes).await?;
        Metadata::clear_released_record_replay(&self.runtime, &batch.released, replay_slots)
            .await?;
        if !batch.retired.is_empty() {
            let removals: Vec<String> = batch.retired.into_iter().collect();
            let retired_bytes: Vec<Vec<u8>> =
                removals.iter().map(|s| s.as_bytes().to_vec()).collect();
            self.runtime.stage_record_file_deletes(&retired_bytes)?;
            transaction::stage_local_file_refs(
                &self.runtime,
                local_file_ref::SidecarPlan {
                    ops: removals
                        .into_iter()
                        .map(local_file_ref::SidecarOp::Remove)
                        .collect(),
                },
            )?;
        }
        Ok(count)
    }

    pub(crate) async fn release_schema_saved_replay_batch(
        &self,
        schema_name: &str,
        index_keys: Vec<Vec<u8>>,
        replay_slots: &[&'static str],
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        Metadata::clear_released_saved_replay(&self.runtime, schema_name, index_keys, replay_slots)
            .await
    }

    pub(crate) async fn stage_records(
        &self,
        schema: &Schema,
        changes: Vec<RecordChange>,
        mutation_types: &[MutationType],
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        let missing = changes
            .iter()
            .any(|c| c.after.is_live() && c.after.file.is_none());
        if schema.file_required && missing {
            return Err(inv("this record requires a file"));
        }
        let (main, files, written) =
            encode::encode_batch(schema, changes, mutation_types, &self.content_key)?;
        let (puts, deletes, refs) = encode_files(&self.issuer, &self.content_key, files)?;
        self.main.batch_mutate(main).await?;
        if !puts.is_empty() {
            self.cas().batch_mutate(puts).await?;
        }
        if !deletes.is_empty() {
            self.runtime.stage_record_file_deletes(&deletes)?;
        }
        self.runtime.stage_written_records(written);
        transaction::stage_local_file_refs(&self.runtime, refs).map_err(SchemaError::from)
    }

    /// The index row of one alternate address of one record: its key and its value.
    pub(crate) fn alternate_row(
        &self,
        schema: &Schema,
        name: &str,
        primary: &RecordAddress,
        matched: &KeyValue,
    ) -> Result<(String, Vec<u8>), SchemaError> {
        encode::alternate_row(schema, name, &self.content_key, primary, matched)
    }

    /// Put or delete index rows of the alternate keys of `schema`. The rows are
    /// derived from the records, so this is no record change: nothing is signed
    /// for the spool and the change list gets no entry.
    pub(crate) async fn stage_alternate_rows(
        &self,
        schema: &Schema,
        deletes: Vec<Vec<u8>>,
        puts: Vec<(String, Vec<u8>)>,
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        let rows: Vec<KvMutation> = deletes
            .into_iter()
            .map(KvMutation::delete)
            .chain(
                puts.into_iter()
                    .map(|(key, value)| KvMutation::put(key, value)),
            )
            .collect();
        let prefixes: Vec<String> = release_families(schema)?
            .into_iter()
            .filter(|family| matches!(family.kind(), ReleaseKind::Alternates))
            .map(|family| family.prefix().to_owned())
            .collect();
        for row in &rows {
            if !prefixes.iter().any(|p| row.key().starts_with(p.as_bytes())) {
                return Err(inv("an alternate row has a different owner or family"));
            }
        }
        self.main.batch_mutate(rows).await?;
        Ok(())
    }

    fn require_scope(&self) -> Result<(), SchemaError> {
        transaction::PendingBatch::current(&self.runtime)
            .map(|_| ())
            .ok_or_else(|| inv("record format writes require a complete native write scope"))
    }
}

#[derive(Default)]
struct ReleasedBatch {
    deletes: Vec<KvMutation>,
    retired: BTreeSet<String>,
    released: Vec<String>,
}

fn collect_released_rows(
    keys: Vec<Vec<u8>>,
    stored: Vec<Option<Vec<u8>>>,
    kind: ReleaseKind,
) -> Result<ReleasedBatch, SchemaError> {
    let mut out = ReleasedBatch::default();
    for (key_bytes, value) in keys.into_iter().zip(stored) {
        let Some(value) = value else { continue };
        let hides = value.len() as u64;
        match kind {
            ReleaseKind::Records => {
                let key =
                    std::str::from_utf8(&key_bytes).map_err(|e| inv(format!("bad key: {e}")))?;
                if key.starts_with(RECORD_PREFIX) {
                    let record =
                        StoredRecord::decode(&value).map_err(|e| inv(format!("bad {key}: {e}")))?;
                    if let Some(version) = record.file_version {
                        out.retired.insert(record_file_path(key, &version)?);
                    }
                    out.released.push(key.to_owned());
                }
            }
            ReleaseKind::AppliedDeletes => {
                let key =
                    std::str::from_utf8(&key_bytes).map_err(|e| inv(format!("bad key: {e}")))?;
                if let Some(rec) = key
                    .strip_prefix(disk_format::kv::APPLIED_DELETE_FAMILY)
                    .and_then(|r| r.strip_prefix(':'))
                    .filter(|r| r.starts_with(RECORD_PREFIX))
                {
                    out.released.push(rec.to_owned());
                }
            }
            ReleaseKind::Alternates | ReleaseKind::InlineFiles => {}
        }
        out.deletes.push(KvMutation::trim(key_bytes, hides));
    }
    Ok(out)
}
