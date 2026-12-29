//! Types of the SDK `/api/v2/*` routes and of the CLI JSON outputs (`lastdb status --json`,
//! `lastdb ops --json`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::owner_admin::StatusDatabasesSummary;
use crate::owner_status::StatusCloudSync;
use crate::schema_def::{SchemaAlternateKeyState, SchemaListRow, SchemaWithState};
#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `GET /api/v2/version` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct VersionReply {
    pub api_version: u32,
    pub build: String,
    pub extensions: Vec<crate::version::Extension>,
    pub instance_id: String,
    /// The one app API version this node binds.
    pub app_api_version: u32,
}

/// `GET /api/v2/system/identity` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct IdentityReply {
    pub user_id: String,
    /// The owner hash of this node: an upgrade checks that the new daemon serves the same owner.
    /// It is the LastDB Cloud account id; `account_id` is the preferred name of the same value.
    pub user_hash: String,
    pub public_key: String,
    /// The LastDB Cloud account id of this node: the same value as `user_hash`, under its
    /// preferred name. An older node sends only `user_hash`.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub account_id: Option<String>,
}

/// `GET /api/v2/schemas` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemasListReply {
    pub schemas: Vec<SchemaListRow>,
    /// Always null. This action returns the whole list and accepts no cursor.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
    pub count: usize,
    pub ready: bool,
    pub counts_included: bool,
    pub full_included: bool,
    pub identity_algo_version: u32,
    pub newer_identity_algo_count: usize,
    pub newer_identity_algo_schemas: Vec<String>,
}

/// `GET /api/v2/schema/{name}` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaDetailReply {
    pub schema: SchemaWithState,
    /// The state of each alternate key, by marked field name. Empty when the schema has none.
    pub key_states: BTreeMap<String, SchemaAlternateKeyState>,
}

/// `POST /api/v2/databases` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CreateDatabaseRequest {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    #[serde(deserialize_with = "crate::some")]
    pub database: Option<String>,
}

/// `POST /api/v2/databases/accept` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AcceptDatabaseLinkRequest {
    pub link: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub name: Option<String>,
}

/// `lastdb status --json` output shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliStatusJson {
    pub home: String,
    pub socket: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub relay_url: Option<String>,
    pub app_socket: String,
    pub running: bool,
    pub daemon_status: String,
    pub daemon_pid_alive: bool,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub health_error: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub daemon_build: Option<String>,
    pub cli_build: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub build_agreement: Option<String>,
    /// `status.cloud_sync` of the daemon; null when it is not running.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusCloudSync>"))]
    pub cloud_sync: Option<StatusCloudSync>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<CliWarmSet>"))]
    pub warm_set: Option<CliWarmSet>,
    pub notes: Vec<String>,
    /// `status.databases` of the daemon; null when it is not running.
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Nullable<StatusDatabasesSummary>")
    )]
    pub databases: Option<StatusDatabasesSummary>,
    pub telemetry_enabled: bool,
    pub upgrade: String,
}

/// The warm set counters of `lastdb status --json`, from `native_disk` of `/api/v2/db/storage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliWarmSet {
    pub records: u64,
    pub used_bytes: u64,
    pub limit_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub purged: u64,
}

/// One row of `calls` in `GET /api/v2/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsCallRow {
    pub caller: String,
    /// The X-LastDB-Client name; null when the caller sent none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub client: Option<String>,
    pub call: String,
    pub count: u64,
    pub items: u64,
    pub total_ns: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub mean_ns: Option<u64>,
    pub slowest_ns: u64,
    /// Refused calls by error code.
    pub refused: BTreeMap<String, u64>,
    #[serde(
        default,
        deserialize_with = "crate::some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "OpsReadPhases"))]
    pub read_phases: Option<OpsReadPhases>,
}

/// Wall time by phase, socket worker CPU coverage and encoded reply sizes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsReadTiming {
    pub reads: u64,
    pub receive_ns: u64,
    pub execute_ns: u64,
    pub encode_ns: u64,
    pub send_ns: u64,
    pub worker_cpu_ns: u64,
    pub cpu_samples: u64,
    pub response_bytes: u64,
    pub send_errors: u64,
}

/// Totals and the complete breakdown of one slowest measured read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsReadPhases {
    pub total: OpsReadTiming,
    pub slowest: OpsReadTiming,
}

/// One row of `schemas` in `GET /api/v2/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsSchemaRow {
    pub caller: String,
    /// The X-LastDB-Client name; null when the caller sent none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub client: Option<String>,
    pub schema: String,
    pub op: String,
    pub items: u64,
    pub total_ns: u64,
}

/// One phase row inside [`OpsWritePhases`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsWritePhaseRow {
    pub phase: String,
    pub total_ns: u64,
    pub slowest_ns: u64,
}

/// Write phase timing summary in `GET /api/v2/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct OpsWritePhases {
    pub writes: u64,
    pub phases: Vec<OpsWritePhaseRow>,
}

/// Live `GET /api/v2/ops` and `lastdb ops --json` output shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliOpsJson {
    /// How long the daemon has run, in milliseconds.
    pub uptime_ms: u64,
    pub calls: Vec<OpsCallRow>,
    pub schemas: Vec<OpsSchemaRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OpsWritePhases"))]
    pub write_phases: Option<OpsWritePhases>,
}

/// What the history lines of a `lastdb ops --since` window cover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliOpsWindow {
    /// The length of the window, in milliseconds.
    pub since_ms: u64,
    /// The time of the oldest line, in milliseconds since the Unix epoch; null when the window
    /// holds no line.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub from_ms: Option<u64>,
    /// The time of the window end, in milliseconds since the Unix epoch; null when the window
    /// holds no line.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub to_ms: Option<u64>,
    pub lines: u64,
    /// The count of daemon runs the lines come from.
    pub daemons: u64,
    pub builds: Vec<String>,
    pub skipped_lines: u64,
    pub skipped_files: u64,
}

/// Commit log flushes summed over a `lastdb ops --since` window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliOpsCommitLog {
    pub flushes: u64,
    pub flush_micros: u64,
    pub mean_flush_micros: u64,
    pub max_memory_commits: u64,
    pub max_memory_bytes: u64,
}

/// Historical `lastdb ops --since <window> --json` output shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CliOpsSinceJson {
    pub window: CliOpsWindow,
    pub calls: Vec<OpsCallRow>,
    pub schemas: Vec<OpsSchemaRow>,
    pub write_phases: OpsWritePhases,
    /// Null when no line of the window carries commit log counters.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<CliOpsCommitLog>"))]
    pub commit_log: Option<CliOpsCommitLog>,
}
