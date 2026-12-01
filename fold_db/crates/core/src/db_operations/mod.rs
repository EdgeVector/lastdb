//! Database operations coordinator, storage reports, writer watch, and page scopes.

pub(crate) mod record_store;
pub(crate) mod schema_store;

pub use crate::storage::disk_pack::transaction::phases::WritePhases;
pub use crate::storage::format::metadata::{Change, ChangePage, CHANGES_PAGE};
pub use record_store::{
    AlternateIndexReport, KeyFillState, KeyFills, RecordDeleteLedgerEntry, RecordStore,
};
pub use schema_store::{RetentionFloors, SchemaStore};

pub mod alternate_keys {
    pub use crate::storage::format::records::{AlternateEntry, MAX_ALTERNATE_ENTRIES};
    pub use lastdb_model::field_key_id::alternate_field_key_id as field_key;

    pub(crate) fn invalid(message: &str) -> crate::schema::SchemaError {
        crate::schema::SchemaError::InvalidData(message.into())
    }
}

use crate::error::FoldDbError;
use crate::platform::env_flag;
use crate::schema::types::{field::FilterUtils, KeyValue, SchemaError};
use crate::storage::bind::{self, BoundFormat};
use crate::storage::disk_pack::{
    transaction::{self, blocked::write_scopes},
    PackNamespacedStore, PackReadScope, PackRuntime,
};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::metadata::Metadata;
use chrono::{DateTime, Utc};
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use lastdb_model::record_value::StoredRecord;
use record_store::RangeWalk;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaStorage {
    pub schema_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub bytes: u64,
    #[serde(default)]
    pub record_count: u64,
    #[serde(default)]
    pub record_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaStorageReport {
    pub measured_at: DateTime<Utc>,
    pub heavy: bool,
    pub per_schema: Vec<SchemaStorage>,
    pub total_logical_bytes: u64,
    #[serde(default)]
    pub total_records: u64,
    #[serde(default)]
    pub total_record_bytes: u64,
    pub schema_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaRecordKey {
    pub hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub range: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaRecordKeysReport {
    pub schema: String,
    pub schema_id: String,
    pub key_definition: schema_types::record_keys::RecordKeyDefinition,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_filter: Option<String>,
    pub field_key: String,
    pub keys: Vec<SchemaRecordKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub truncated: bool,
}

#[derive(Debug)]
pub struct WriterWatch {
    mark: u64,
    last_other: Option<Instant>,
    quiet: Duration,
}

impl Default for WriterWatch {
    fn default() -> Self {
        let secs = env_flag::var_or("LASTDB_MAINTENANCE_QUIET_SECS", 60);
        Self {
            mark: write_scopes(),
            last_other: None,
            quiet: Duration::from_secs(secs),
        }
    }
}

/// Run one write request and return the time its write scopes spent waiting for the write
/// gates, reading and staging, and committing. See [`WritePhases`].
pub async fn measure_write_phases<F: std::future::Future>(work: F) -> (F::Output, WritePhases) {
    transaction::phases::measure(work).await
}

impl WriterWatch {
    pub async fn measure<F: std::future::Future>(work: F) -> (F::Output, Duration, u64) {
        let (output, cost) = transaction::blocked::measure(work).await;
        (output, cost.blocked, cost.scopes)
    }

    pub fn writer_present(&mut self, own: u64) -> bool {
        let now = write_scopes();
        let others = now.saturating_sub(self.mark).saturating_sub(own);
        self.mark = now;
        if others > 0 {
            self.last_other = Some(Instant::now());
        }
        others > 0 || self.last_other.is_some_and(|at| at.elapsed() < self.quiet)
    }

    pub fn rest_may_end(&mut self) -> bool {
        !self.writer_present(0)
    }
}

impl RecordDeleteLedgerEntry {
    pub fn erasure(verb: &str, caller: &str, schema: &str, described_key: &str) -> Self {
        let mut h = Sha256::new();
        h.update(schema.as_bytes());
        h.update([0u8]);
        h.update(described_key.as_bytes());
        Self {
            verb: verb.to_owned(),
            at: Utc::now().to_rfc3339(),
            caller: caller.to_owned(),
            schema: schema.to_owned(),
            key_fingerprint: format!("{:x}", h.finalize()),
            records_erased: 0,
            file_records_erased: 0,
        }
    }
}

#[derive(Clone)]
pub struct DbOperations {
    runtime: Arc<PackRuntime>,
    schema_store: SchemaStore,
    record_store: RecordStore,
    metadata: Metadata,
}

impl DbOperations {
    /// Bind one concrete format with the node key.
    pub(crate) async fn from_namespaced_store_with_content_and_field_keys(
        store: PackNamespacedStore,
        node_key: [u8; 32],
        writer_id: String,
    ) -> Result<Self, StorageError> {
        let BoundFormat {
            runtime,
            schemas,
            records,
            metadata,
        } = bind::open(store, node_key).await?;
        Ok(Self {
            runtime,
            schema_store: SchemaStore::new(schemas, metadata.clone(), writer_id),
            record_store: RecordStore::new(records, node_key),
            metadata,
        })
    }

    pub fn schemas(&self) -> &SchemaStore {
        &self.schema_store
    }

    pub fn records(&self) -> &RecordStore {
        &self.record_store
    }

    pub async fn read_scope(&self) -> StorageResult<PackReadScope> {
        PackReadScope::for_runtime(&self.runtime).await
    }

    pub(crate) fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Read the changes list after `after` from one committed view.
    pub async fn changes_after(
        &self,
        after: u64,
        limit: usize,
        schemas: &[String],
    ) -> Result<ChangePage, SchemaError> {
        self.read_scope()
            .await?
            .run_result(self.metadata.changes_after(after, limit, schemas))
            .await
    }

    pub fn native_runtime(&self) -> Arc<PackRuntime> {
        Arc::clone(&self.runtime)
    }

    /// Capture native files and the verified bytes of local file references.
    pub async fn capture_synced_snapshot(
        &self,
    ) -> StorageResult<Option<crate::storage::disk_pack::snapshot::DatabaseSnapshot>> {
        self.runtime
            .capture_synced_snapshot(zeroize::Zeroizing::new(self.record_store.node_key))
            .await
    }

    /// Preserve the files of a home that held data before it began to capture writes, as the
    /// cut of its first snapshot. See [`PackRuntime::begin_first_snapshot`].
    pub async fn begin_first_snapshot(&self) -> StorageResult<()> {
        self.runtime
            .begin_first_snapshot(zeroize::Zeroizing::new(self.record_store.node_key))
            .await
    }

    /// Open the preserved cut of the first snapshot. See [`PackRuntime::capture_initial_snapshot`].
    pub async fn capture_initial_snapshot(
        &self,
    ) -> StorageResult<Option<crate::storage::disk_pack::snapshot::DatabaseSnapshot>> {
        self.runtime
            .capture_initial_snapshot(zeroize::Zeroizing::new(self.record_store.node_key))
            .await
    }

    #[must_use]
    pub fn batch_operation_limit(&self) -> usize {
        self.runtime.batch_operation_limit()
    }

    pub async fn flush(&self) -> Result<(), SchemaError> {
        Ok(self.runtime.flush().await?)
    }

    pub async fn schema_storage_report(&self) -> Result<SchemaStorageReport, FoldDbError> {
        let schemas = self
            .schemas()
            .get_all_schemas()
            .await
            .map_err(|e| FoldDbError::Database(format!("list schemas: {e}")))?;
        let spaces: HashMap<String, &str> = schemas
            .values()
            .map(|s| (record_space_uuid(&s.name), s.name.as_str()))
            .collect();
        let (mut per_schema, total_logical_bytes) =
            scan_record_storage(&self.record_store, &spaces)
                .await
                .map_err(|e| FoldDbError::Database(format!("schema record storage: {e}")))?;
        let mut display = HashMap::new();
        for (key, s) in &schemas {
            let label = s
                .descriptive_name
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or(s.name.trim());
            if !label.is_empty() {
                for a in [
                    Some(key.as_str()),
                    Some(s.name.as_str()),
                    s.identity_hash.as_deref(),
                ]
                .into_iter()
                .flatten()
                {
                    display.insert(a, label);
                }
            }
        }
        for row in &mut per_schema {
            row.display_name = display
                .get(row.schema_name.as_str())
                .filter(|&&l| l != row.schema_name)
                .map(|&l| l.to_owned());
        }
        Ok(SchemaStorageReport {
            measured_at: Utc::now(),
            heavy: true,
            total_records: per_schema.iter().map(|s| s.record_count).sum(),
            total_record_bytes: per_schema.iter().map(|s| s.record_bytes).sum(),
            schema_count: per_schema.len() as u64,
            per_schema,
            total_logical_bytes,
        })
    }
}

async fn scan_record_storage(
    records: &RecordStore,
    spaces: &HashMap<String, &str>,
) -> Result<(Vec<SchemaStorage>, u64), SchemaError> {
    let end = FilterUtils::create_prefix_end(RECORD_PREFIX)?;
    let mut walk = RangeWalk::new(RECORD_PREFIX.as_bytes(), end.as_bytes(), 16);
    let mut totals = HashMap::<String, (u64, u64)>::new();
    while !walk.done() {
        let rows = records
            .walk_step(&mut walk)
            .await
            .map_err(|e| SchemaError::InvalidData(format!("record storage scan: {e}")))?;
        let mut page_bytes = 0u64;
        for (key, value) in &rows {
            page_bytes += (key.len() + value.len()) as u64;
            let rec = StoredRecord::decode(value).map_err(|e| {
                SchemaError::InvalidData(format!("record storage scan: a stored record: {e}"))
            })?;
            if !rec.is_live() {
                continue;
            }
            let space = key
                .strip_prefix(RECORD_PREFIX.as_bytes())
                .and_then(|rest| {
                    let at = rest.iter().position(|&b| b == b':')?;
                    std::str::from_utf8(rest.get(..at)?).ok()
                })
                .ok_or_else(|| {
                    SchemaError::InvalidData(
                        "record storage scan: a record key has no space".into(),
                    )
                })?;
            let name = spaces
                .get(space)
                .map_or_else(|| format!("{RECORD_PREFIX}{space}"), |&n| n.to_owned());
            let entry = totals.entry(name).or_default();
            entry.0 += 1;
            entry.1 += value.len() as u64;
        }
        if !rows.is_empty() {
            let avg = (page_bytes / rows.len() as u64).max(1);
            walk.set_limit(
                usize::try_from((8 * 1024 * 1024) / avg)
                    .unwrap_or(4096)
                    .clamp(16, 4096),
            );
        }
    }
    let mut total_bytes = 0u64;
    let mut per_schema: Vec<SchemaStorage> = totals
        .into_iter()
        .map(|(schema_name, (record_count, record_bytes))| {
            total_bytes += record_bytes;
            SchemaStorage {
                schema_name,
                display_name: None,
                bytes: record_bytes,
                record_count,
                record_bytes,
            }
        })
        .collect();
    per_schema.sort_by(|a, b| {
        b.bytes
            .cmp(&a.bytes)
            .then_with(|| a.schema_name.cmp(&b.schema_name))
    });
    Ok((per_schema, total_bytes))
}

tokio::task_local! {
    static PAGE_END: RefCell<PageEnd>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PageEnd {
    pub resume: Option<KeyValue>,
}

pub(crate) fn page_can_resume() -> bool {
    PAGE_END.try_with(|_| ()).is_ok()
}

pub(crate) fn note_page_resume(resume: KeyValue) {
    let _ = PAGE_END.try_with(|end| end.borrow_mut().resume = Some(resume));
}

pub async fn with_query_page_tally<F: std::future::Future>(fut: F) -> (F::Output, PageEnd) {
    PAGE_END
        .scope(RefCell::new(PageEnd::default()), async move {
            (fut.await, PAGE_END.with(RefCell::take))
        })
        .await
}
