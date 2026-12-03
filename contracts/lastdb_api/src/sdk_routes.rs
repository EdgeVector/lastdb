//! Typed wire DTOs for the 6 SDK `/api/*` routes and CLI JSON outputs (`lastdb status --json`, `lastdb ops --json`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `GET /api/version` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct VersionReply {
    pub ok: bool,
    pub api_version: u32,
    pub build: String,
    pub capabilities: BTreeMap<String, bool>,
    pub extensions: Vec<String>,
    pub instance_id: String,
    pub min_supported_api_version: u32,
    pub app_api_version: u32,
    pub min_supported_app_api_version: u32,
    pub current_outbox_format_version: u32,
    pub min_supported_outbox_format_version: u32,
}

/// `GET /api/system/auto-identity` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AutoIdentityReply {
    pub user_id: String,
    pub user_hash: String,
    pub public_key: String,
}

/// `GET /api/schemas` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SchemasListReply {
    pub ok: bool,
    pub user_hash: String,
    pub schemas: Vec<Value>,
    pub count: usize,
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub counts_included: bool,
    #[serde(default)]
    pub full_included: bool,
    #[serde(default)]
    pub identity_algo_version: u32,
    #[serde(default)]
    pub newer_identity_algo_count: usize,
    #[serde(default)]
    pub newer_identity_algo_schemas: Vec<String>,
}

/// `GET /api/schema/{name}` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SchemaDetailReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema: Value,
    #[serde(default)]
    pub key_states: BTreeMap<String, Value>,
}

/// `POST /api/databases` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateDatabaseRequest {
    pub name: String,
    /// Create with member publishing. The omitted value uses the publisher's history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub multi_writer: Option<bool>,
    #[serde(
        rename = "databaseId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub database_id: Option<String>,
}

/// `POST /api/databases/accept` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcceptDatabaseLinkRequest {
    pub link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// `lastdb status --json` output shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CliStatusJson {
    pub home: String,
    pub socket: String,
    pub relay_url: Option<String>,
    pub app_socket: String,
    pub running: bool,
    pub daemon_status: String,
    pub daemon_pid_alive: bool,
    pub health_error: Option<String>,
    pub daemon_build: Option<String>,
    pub cli_build: String,
    pub build_agreement: Option<String>,
    pub cloud_sync: Option<Value>,
    pub warm_set: Option<Value>,
    pub notes: Vec<String>,
    pub databases: Option<Value>,
    #[serde(default)]
    pub telemetry_enabled: bool,
    pub upgrade: String,
}

/// One row of `calls` in `GET /api/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OpsCallRow {
    pub caller: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    pub call: String,
    pub count: u64,
    pub items: u64,
    pub total_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_ns: Option<u64>,
    pub slowest_ns: u64,
    #[serde(default)]
    pub refused: BTreeMap<String, u64>,
}

/// One row of `schemas` in `GET /api/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OpsSchemaRow {
    pub caller: String,
    #[serde(default)]
    pub client: Option<String>,
    pub schema: String,
    pub op: String,
    pub items: u64,
    pub total_ns: u64,
}

/// One phase row inside [`OpsWritePhases`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OpsWritePhaseRow {
    pub phase: String,
    pub total_ns: u64,
    pub slowest_ns: u64,
}

/// Write phase timing summary in `GET /api/ops` and `lastdb ops --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OpsWritePhases {
    pub writes: u64,
    pub phases: Vec<OpsWritePhaseRow>,
}

/// Live `GET /api/ops` and `lastdb ops --json` output shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CliOpsJson {
    pub ok: bool,
    pub user_hash: String,
    pub uptime_secs: u64,
    pub calls: Vec<OpsCallRow>,
    pub schemas: Vec<OpsSchemaRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_phases: Option<OpsWritePhases>,
}

/// Historical `lastdb ops --since <window> --json` output shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CliOpsSinceJson {
    pub window: Value,
    pub calls: Vec<OpsCallRow>,
    pub schemas: Vec<OpsSchemaRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_phases: Option<OpsWritePhases>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_log: Option<Value>,
}
