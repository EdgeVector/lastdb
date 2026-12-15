//! Owner Socket API types: status, database maintenance, backups, and write status.

use serde::{Deserialize, Serialize};

use crate::owner_db::{
    BackupReport, DbAlternateKeysSchema, DbAlternateKeysWork, DbCleanupStatus, DbDeleteLedgerEntry,
    DbNativeDisk, DbNativeFlush, DbRetentionPolicy, DbSchemaStorageReport, DbStorageDiagnostics,
};
use crate::owner_status::{
    StatusCloudSync, StatusCommitLog, StatusDatabaseRow, StatusSpool, StatusUdsPool,
    StatusUnavailableDatabase,
};
use crate::types::DatabaseName;
#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `POST /api/v2/cloud/wake` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudWakeReply {
    pub restarting: bool,
}

/// Build metadata block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BuildInfo {
    pub version: String,
}

/// Databases summary block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct NodeStatusBody {
    pub build: BuildInfo,
    /// When the daemon started, in milliseconds since the Unix epoch.
    pub process_start_ms: u64,
    /// How long the daemon has run, in milliseconds.
    pub uptime_ms: u64,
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

/// `GET /api/v2/status` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusReply {
    pub status: NodeStatusBody,
}

/// `shed` object inside [`AdminShedReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ShedOutcome {
    pub target_met: bool,
    pub records_purged: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub error: Option<String>,
}

/// `POST /api/v2/admin/shed` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AdminShedReply {
    pub shed: ShedOutcome,
}

/// `GET /api/v2/db/schemas` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemasReply {
    pub schema_storage: DbSchemaStorageReport,
}

/// Body of an owner `POST` route that takes only the database: `POST /api/v2/admin/shed` and
/// `POST /api/v2/db/flush`. An empty body is the default database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabaseScopeRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
}

/// `POST /api/v2/db/flush` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbFlushReply {
    pub durable: bool,
    pub native_flush: DbNativeFlush,
}

/// `POST /api/v2/db/cleanup` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCleanupRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub request_id: Option<String>,
}

/// `GET | POST /api/v2/db/cleanup` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbCleanupReply {
    pub cleanup: DbCleanupStatus,
}

/// Optional `POST /api/v2/db/storage` request body when `LASTDB_SNAPSHOT_TIMING` is enabled.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbStorageRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    #[serde(default)]
    pub inventory: bool,
}

/// `GET | POST /api/v2/db/storage` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbStorageReply {
    pub native_disk: DbNativeDisk,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DbStorageDiagnostics"))]
    pub storage_diagnostics: Option<DbStorageDiagnostics>,
}

/// `delete_ledger` object inside [`DbDeleteLedgerReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DeleteLedgerBody {
    pub count: usize,
    pub entries: Vec<DbDeleteLedgerEntry>,
}

/// `GET /api/v2/db/delete-ledger` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbDeleteLedgerReply {
    pub delete_ledger: DeleteLedgerBody,
}

/// The `action` of `POST /api/v2/db/schema-retention`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DbSchemaRetentionAction {
    Get,
    Set,
    Clear,
    Partitions,
}

/// `POST /api/v2/db/schema-retention` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemaRetentionRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub action: DbSchemaRetentionAction,
    pub schema: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub ttl_ms: Option<u64>,
    #[serde(default)]
    pub hash_partitions: Vec<String>,
    #[serde(default)]
    pub confirm_expire_existing: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
}

/// `POST /api/v2/db/schema-retention` reply for `action = "partitions"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemaRetentionPartitionsReply {
    pub schema: String,
    pub observed_hash_partitions: Vec<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
}

/// `POST /api/v2/db/schema-retention` reply for `action = "get" | "set" | "clear"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbSchemaRetentionPolicyReply {
    pub schema: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<DbRetentionPolicy>"))]
    pub retention_policy: Option<DbRetentionPolicy>,
    pub anchor: String,
    pub existing_records_may_expire: bool,
}

/// `POST /api/v2/db/schema-retention` reply union.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DbSchemaRetentionReply {
    Partitions(DbSchemaRetentionPartitionsReply),
    Policy(DbSchemaRetentionPolicyReply),
}

/// The `action` of `POST /api/v2/db/alternate-keys`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DbAlternateKeysAction {
    Check,
    Rebuild,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// `POST /api/v2/db/alternate-keys` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbAlternateKeysRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub action: DbAlternateKeysAction,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub schema: Option<String>,
}

/// `alternate_index` object inside [`DbAlternateKeysReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AlternateIndexBody {
    pub action: DbAlternateKeysAction,
    pub schemas: Vec<DbAlternateKeysSchema>,
    pub work: Vec<DbAlternateKeysWork>,
}

/// `POST /api/v2/db/alternate-keys` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DbAlternateKeysReply {
    pub alternate_index: AlternateIndexBody,
}

/// `POST /api/v2/backup/snapshot` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackupSnapshotRequest {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    #[serde(default)]
    pub sweep: bool,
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

/// `POST /api/v2/backup/snapshot` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackupSnapshotPostReply {
    pub database: String,
    pub nonce: String,
}

/// `GET /api/v2/backup/snapshot` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackupSnapshotGetReply {
    pub ready: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "BackupReport"))]
    pub report: Option<BackupReport>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub error: Option<String>,
}

/// `POST /api/v2/databases/{database}/write/status` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabaseWriteStatusRequest {
    pub mutation_id: String,
}
