//! Owner Socket API reports of database maintenance: storage, flush, cleanup, native disk
//! status, delete ledger, retention, alternate keys, and backup results.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// Storage of one schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemaStorage {
    pub schema_name: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub display_name: Option<String>,
    pub bytes: u64,
    pub record_count: u64,
    pub record_bytes: u64,
}

/// `schema_storage` of `GET /api/v2/db/schemas`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemaStorageReport {
    /// When the report was measured, in milliseconds since the Unix epoch.
    pub measured_at_ms: u64,
    pub heavy: bool,
    pub per_schema: Vec<DbSchemaStorage>,
    pub total_logical_bytes: u64,
    pub total_records: u64,
    pub total_record_bytes: u64,
    pub schema_count: u64,
}

/// `native_flush` of `POST /api/v2/db/flush`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbNativeFlush {
    pub generation: u64,
    pub head: u64,
    pub target_seq: u64,
    pub completed_seq: u64,
}

/// Phase of the native cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DbCleanupPhase {
    Idle,
    Pending,
    Running,
    WaitingForReads,
    Retrying,
    RecoveryRequired,
    Complete,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// Store frontiers and generations a cleanup targets or completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCleanupBoundary {
    pub main_head: u64,
    pub cas_head: u64,
    pub main_generation: u64,
    pub cas_generation: u64,
}

/// Cleanup counters of one run home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCleanupHome {
    pub tiered_runs: u64,
    pub merging_runs: u64,
    pub held_retired_bytes: u64,
    pub removed_files: u64,
}

/// Native cleanup status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCleanupStatus {
    pub version: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub request_id: Option<String>,
    pub phase: DbCleanupPhase,
    pub complete: bool,
    pub scope: String,
    pub main_home: String,
    pub cas_home: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub requested_at_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbCleanupBoundary>"))]
    pub target: Option<DbCleanupBoundary>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub completed_at_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbCleanupBoundary>"))]
    pub completed_through: Option<DbCleanupBoundary>,
    pub merge_steps_since_resume: u64,
    pub main: DbCleanupHome,
    pub cas: DbCleanupHome,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub last_error: Option<String>,
    pub backup_copies_excluded: bool,
    pub live_cas_orphan_repair_included: bool,
}

/// Outcome of CAS delete recovery at open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DbCasDeleteRecoveryOutcome {
    MainNotPublished,
    Completed,
    AlreadyComplete,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// CAS delete recovery done at open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCasDeleteRecovery {
    pub outcome: DbCasDeleteRecoveryOutcome,
    pub intent_keys: u64,
    pub main_head: u64,
    pub cas_head_before: u64,
    pub cas_head_after: u64,
    pub intent_released: bool,
}

/// Warm set byte counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCoreWarmBytes {
    pub limit_bytes: u64,
    pub used_bytes: u64,
    pub peak_bytes: u64,
    pub record_bytes: u64,
    pub purged_bytes: u64,
    pub over_limit_admissions: u64,
}

/// `native_disk` of `/api/v2/db/storage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbNativeDisk {
    pub cleanup: DbCleanupStatus,
    pub generation: u64,
    pub head: u64,
    pub accepted_batch: bool,
    pub accepted_batches: u64,
    pub accepted_seq: u64,
    pub completed_seq: u64,
    pub writer_failed: bool,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbCasDeleteRecovery>"))]
    pub cas_delete_recovery: Option<DbCasDeleteRecovery>,
    pub warm_records: u64,
    pub core_warm_held: u64,
    pub core_warm_hits: u64,
    pub core_warm_misses: u64,
    pub core_warm_purged: u64,
    pub core_warm_bytes: DbCoreWarmBytes,
    pub local_file_ref_bytes: u64,
}

/// Newest-key inventory of one run home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbLogicalInventory {
    pub complete: bool,
    pub merged_keys: u64,
}

/// Published root of one run home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbRunHomeDiagnostics {
    pub generation: u64,
    pub head: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbLogicalInventory>"))]
    pub inventory: Option<DbLogicalInventory>,
}

/// `storage_diagnostics` of `/api/v2/db/storage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbStorageDiagnostics {
    pub main: DbRunHomeDiagnostics,
    pub cas: DbRunHomeDiagnostics,
}

/// One delete audit ledger row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbDeleteLedgerEntry {
    pub verb: String,
    /// When the delete ran, in milliseconds since the Unix epoch.
    pub at_ms: u64,
    pub caller: String,
    pub schema: String,
    pub key_fingerprint: String,
    pub records_erased: u64,
    pub file_records_erased: u64,
}

/// Origin of a retention policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DbRetentionSource {
    Operator,
    Manifest,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// Schema retention policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbRetentionPolicy {
    pub ttl_ms: u64,
    pub source: DbRetentionSource,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub overridden_manifest_ttl_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hash_partitions: Vec<String>,
}

/// Check or rebuild result of one schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbAlternateKeysSchema {
    pub schema: String,
    pub alternate_keys: u64,
    pub records: u64,
    pub rows: u64,
    pub missing_rows: u64,
    pub rows_without_record: u64,
    pub rows_not_matching: u64,
    pub rows_deleted: u64,
    pub rows_written: u64,
    pub millis: u64,
}

/// Phase of an alternate-key work row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DbAlternateKeysWorkPhase {
    Count,
    Rows,
    Records,
    Remove,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// One alternate-key fill or removal work row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbAlternateKeysWork {
    pub id: String,
    pub schema: String,
    pub name: String,
    pub phase: DbAlternateKeysWorkPhase,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub after: Option<String>,
    pub done: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub total: Option<u64>,
}

/// Result of a snapshot request (`nonce=<nonce>`): `request` and the snapshot report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackupSnapshotReport {
    pub request: String,
    pub seq: u64,
    pub files: u64,
    pub snapshot_bytes: u64,
    pub uploaded_files: u64,
    pub uploaded_bytes: u64,
    pub streams: u64,
    pub capture_ms: u64,
    pub upload_ms: u64,
}

/// Result of a sweep request (`sweep=<nonce>`): `request` and what the sweep found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackupSweepReport {
    pub request: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub swept_at_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_blobs: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_blob_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub manifest_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub named_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub named_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub missing_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub entries: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub entry_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub cloud_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub cloud_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub dropped_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub released_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub message: Option<String>,
}

/// The result file of a snapshot or sweep request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[allow(clippy::large_enum_variant)] // one reply per call; boxing only adds an allocation
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum BackupReport {
    Snapshot(BackupSnapshotReport),
    Sweep(BackupSweepReport),
}
