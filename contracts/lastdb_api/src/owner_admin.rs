//! Owner Socket API types: status, database maintenance, backups, and write status.

use serde::{Deserialize, Serialize};

use crate::owner_db::{
    BackupReport, DbAlternateIndexSchema, DbAlternateIndexWork, DbCleanupStatus,
    DbDeleteLedgerEntry, DbNativeDisk, DbNativeFlush, DbRetentionPolicy, DbSchemaStorageReport,
    DbStorageDiagnostics,
};
use crate::owner_status::{
    StatusCloudSync, StatusCommitLog, StatusDatabaseRow, StatusSpool, StatusUdsPool,
    StatusUnavailableDatabase,
};
#[cfg(feature = "schema")]
use crate::types::Nullable;

/// Minimal owner-socket envelope reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EnvelopeOkReply {
    pub ok: bool,
    pub user_hash: String,
}

/// `POST /api/cloud/wake` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudWakeReply {
    pub ok: bool,
    pub user_hash: String,
    pub restarting: bool,
}

/// Build metadata block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BuildInfo {
    pub version: String,
}

/// Databases summary block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StatusDatabasesSummary {
    pub open: usize,
    pub unavailable: Vec<StatusUnavailableDatabase>,
    pub waiting: Vec<StatusUnavailableDatabase>,
    pub all: Vec<StatusDatabaseRow>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub registry_error: Option<String>,
}

/// `status` object inside [`StatusReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NodeStatusBody {
    pub build: BuildInfo,
    pub process_start_ts: u64,
    pub uptime_secs: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusUdsPool>"))]
    pub uds: Option<StatusUdsPool>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusUdsPool>"))]
    pub app_socket: Option<StatusUdsPool>,
    pub cloud_sync: StatusCloudSync,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusSpool>"))]
    pub spool: Option<StatusSpool>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusCommitLog>"))]
    pub commit_log: Option<StatusCommitLog>,
    pub databases: StatusDatabasesSummary,
}

/// `GET /api/status` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StatusReply {
    pub ok: bool,
    pub user_hash: String,
    pub status: NodeStatusBody,
}

/// `shed` object inside [`AdminShedReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShedOutcome {
    pub target_met: bool,
    pub records_purged: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub error: Option<String>,
}

/// `POST /api/admin/shed` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AdminShedReply {
    pub ok: bool,
    pub user_hash: String,
    pub shed: ShedOutcome,
}

/// `GET /api/db/schemas` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbSchemasReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema_storage: DbSchemaStorageReport,
}

/// `POST /api/db/flush` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbFlushReply {
    pub ok: bool,
    pub user_hash: String,
    pub durable: bool,
    pub native_flush: DbNativeFlush,
}

/// `POST /api/db/cleanup` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbCleanupRequest {
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub request_id: Option<String>,
}

/// `GET | POST /api/db/cleanup` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbCleanupReply {
    pub ok: bool,
    pub user_hash: String,
    pub cleanup: DbCleanupStatus,
}

/// Optional `POST /api/db/native-status` request body when `LASTDB_SNAPSHOT_TIMING` is enabled.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbNativeStatusRequest {
    #[serde(default)]
    pub inventory: bool,
}

/// `GET | POST /api/db/native-status` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbNativeStatusReply {
    pub ok: bool,
    pub user_hash: String,
    pub native_disk: DbNativeDisk,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "DbStorageDiagnostics"))]
    pub storage_diagnostics: Option<DbStorageDiagnostics>,
}

/// `delete_ledger` object inside [`DbDeleteLedgerReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeleteLedgerBody {
    pub count: usize,
    pub entries: Vec<DbDeleteLedgerEntry>,
}

/// `GET /api/db/delete-ledger` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbDeleteLedgerReply {
    pub ok: bool,
    pub user_hash: String,
    pub delete_ledger: DeleteLedgerBody,
}

/// The `action` of `POST /api/db/schema-retention`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DbSchemaRetentionAction {
    Get,
    Set,
    Clear,
    Partitions,
}

/// `POST /api/db/schema-retention` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbSchemaRetentionRequest {
    pub action: DbSchemaRetentionAction,
    pub schema: String,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub hash_partitions: Vec<String>,
    #[serde(default)]
    pub confirm_expire_existing: bool,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
}

/// `POST /api/db/schema-retention` reply for `action = "partitions"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbSchemaRetentionPartitionsReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema: String,
    pub observed_hash_partitions: Vec<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
}

/// `POST /api/db/schema-retention` reply for `action = "get" | "set" | "clear"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbSchemaRetentionPolicyReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbRetentionPolicy>"))]
    pub retention_policy: Option<DbRetentionPolicy>,
    pub anchor: String,
    pub existing_records_may_expire: bool,
}

/// `POST /api/db/schema-retention` reply union.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum DbSchemaRetentionReply {
    Partitions(DbSchemaRetentionPartitionsReply),
    Policy(DbSchemaRetentionPolicyReply),
}

/// The `action` of `POST /api/db/alternate-index`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DbAlternateIndexAction {
    Check,
    Rebuild,
}

/// `POST /api/db/alternate-index` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbAlternateIndexRequest {
    pub action: DbAlternateIndexAction,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub schema: Option<String>,
}

/// `alternate_index` object inside [`DbAlternateIndexReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AlternateIndexBody {
    pub action: DbAlternateIndexAction,
    pub schemas: Vec<DbAlternateIndexSchema>,
    pub work: Vec<DbAlternateIndexWork>,
}

/// `POST /api/db/alternate-index` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbAlternateIndexReply {
    pub ok: bool,
    pub user_hash: String,
    pub alternate_index: AlternateIndexBody,
}

/// `POST /api/backup/snapshot` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackupSnapshotRequest {
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    #[serde(default)]
    pub reclaim: bool,
    /// For the first snapshot of a copied home only: erase what the relay holds of the
    /// database first (`database.reset`), then publish. The old relay copy is gone after it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub erase_old_backup: bool,
    /// Erase what the relay holds of the named owned database, which is not the default one,
    /// and stop syncing it on this node (`lastdb home copy --erase-old-backup`). No snapshot is
    /// taken: the reply has an empty nonce. A database with members is refused.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub erase_relay_copy: bool,
}

/// `POST /api/backup/snapshot` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackupSnapshotPostReply {
    pub ok: bool,
    pub user_hash: String,
    pub database_id: String,
    pub nonce: String,
}

/// `GET /api/backup/snapshot` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackupSnapshotGetReply {
    pub ok: bool,
    pub user_hash: String,
    pub ready: bool,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "BackupReport"))]
    pub report: Option<BackupReport>,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub error: Option<String>,
}

/// `POST /api/databases/{database}/write/status` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseWriteStatusRequest {
    pub mutation_id: String,
}
