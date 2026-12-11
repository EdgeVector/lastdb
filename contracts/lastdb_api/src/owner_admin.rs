//! Tier 2 Owner Socket API DTOs: status, database maintenance, backups, and write status.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Minimal owner-socket envelope reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EnvelopeOkReply {
    pub ok: bool,
    pub user_hash: String,
}

/// `POST /api/cloud/wake` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CloudWakeReply {
    pub ok: bool,
    pub user_hash: String,
    pub restarting: bool,
}

/// Build metadata block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BuildInfo {
    pub version: String,
}

/// Databases summary block inside [`NodeStatusBody`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StatusDatabasesSummary {
    pub open: usize,
    pub unavailable: Vec<Value>,
    pub waiting: Vec<Value>,
    pub all: Vec<Value>,
    pub registry_error: Option<String>,
}

/// `status` object inside [`StatusReply`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct NodeStatusBody {
    pub build: BuildInfo,
    pub process_start_ts: u64,
    pub uptime_secs: u64,
    pub uds: Option<Value>,
    pub app_socket: Option<Value>,
    pub cloud_sync: Value,
    pub spool: Option<Value>,
    pub commit_log: Option<Value>,
    pub databases: StatusDatabasesSummary,
}

/// `GET /api/status` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StatusReply {
    pub ok: bool,
    pub user_hash: String,
    pub status: NodeStatusBody,
}

/// `shed` object inside [`AdminShedReply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ShedOutcome {
    pub target_met: bool,
    pub records_purged: u64,
    pub error: Option<String>,
}

/// `POST /api/admin/shed` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AdminShedReply {
    pub ok: bool,
    pub user_hash: String,
    pub shed: ShedOutcome,
}

/// `GET /api/db/schemas` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbSchemasReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema_storage: Value,
}

/// `POST /api/db/flush` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbFlushReply {
    pub ok: bool,
    pub user_hash: String,
    pub durable: bool,
    pub native_flush: Value,
}

/// `POST /api/db/cleanup` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbCleanupRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// `GET | POST /api/db/cleanup` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbCleanupReply {
    pub ok: bool,
    pub user_hash: String,
    pub cleanup: Value,
}

/// Optional `POST /api/db/native-status` request body when `LASTDB_SNAPSHOT_TIMING` is enabled.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbNativeStatusRequest {
    #[serde(default)]
    pub inventory: bool,
}

/// `GET | POST /api/db/native-status` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbNativeStatusReply {
    pub ok: bool,
    pub user_hash: String,
    pub native_disk: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_diagnostics: Option<Value>,
}

/// `delete_ledger` object inside [`DbDeleteLedgerReply`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DeleteLedgerBody {
    pub count: usize,
    pub entries: Vec<Value>,
}

/// `GET /api/db/delete-ledger` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbDeleteLedgerReply {
    pub ok: bool,
    pub user_hash: String,
    pub delete_ledger: DeleteLedgerBody,
}

/// `POST /api/db/schema-retention` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbSchemaRetentionRequest {
    pub action: String,
    pub schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub hash_partitions: Vec<String>,
    #[serde(default)]
    pub confirm_expire_existing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// `POST /api/db/schema-retention` reply for `action = "partitions"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbSchemaRetentionPartitionsReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema: String,
    pub observed_hash_partitions: Vec<String>,
    pub next_cursor: Option<String>,
}

/// `POST /api/db/schema-retention` reply for `action = "get" | "set" | "clear"`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DbSchemaRetentionPolicyReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema: String,
    pub retention_policy: Option<Value>,
    pub anchor: String,
    pub existing_records_may_expire: bool,
}

/// `POST /api/db/schema-retention` reply union.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum DbSchemaRetentionReply {
    Partitions(DbSchemaRetentionPartitionsReply),
    Policy(DbSchemaRetentionPolicyReply),
}

/// `POST /api/db/alternate-index` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DbAlternateIndexRequest {
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
}

/// `alternate_index` object inside [`DbAlternateIndexReply`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AlternateIndexBody {
    pub action: String,
    pub schemas: Vec<Value>,
    pub work: Value,
}

/// `POST /api/db/alternate-index` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
pub struct BackupSnapshotPostReply {
    pub ok: bool,
    pub user_hash: String,
    pub database_id: String,
    pub nonce: String,
}

/// `GET /api/backup/snapshot` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupSnapshotGetReply {
    pub ok: bool,
    pub user_hash: String,
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `POST /api/databases/{database}/write/status` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseWriteStatusRequest {
    pub mutation_id: String,
}
