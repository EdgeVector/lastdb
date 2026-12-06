//! Tier 2 Owner Socket API DTOs: health, app management, schema admin, identity, and prepare-stop.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::tags::DeclareResolution;

/// Default `upload` value for [`PrepareStopRequest`].
pub const PREPARE_STOP_DEFAULT_UPLOAD: bool = true;
/// Default `deadline_ms` value for [`PrepareStopRequest`] (2 minutes).
pub const PREPARE_STOP_DEFAULT_DEADLINE_MS: u64 = 120_000;
/// Default `hold_ms` value for [`PrepareStopRequest`] (5 minutes).
pub const PREPARE_STOP_DEFAULT_HOLD_MS: u64 = 300_000;

const fn default_prepare_stop_upload() -> bool {
    PREPARE_STOP_DEFAULT_UPLOAD
}

const fn default_prepare_stop_deadline_ms() -> u64 {
    PREPARE_STOP_DEFAULT_DEADLINE_MS
}

const fn default_prepare_stop_hold_ms() -> u64 {
    PREPARE_STOP_DEFAULT_HOLD_MS
}

/// `GET /health` 200 OK reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct HealthOkReply {
    pub status: String,
    pub api_version: u32,
    pub capabilities: BTreeMap<String, bool>,
    pub extensions: Vec<String>,
    pub instance_id: String,
}

/// `GET /health` 503 Service Unavailable reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct HealthErrorReply {
    pub status: String,
    pub error: String,
}

/// `POST /api/apps/bind` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppBindRequest {
    pub app: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `POST /api/apps/bind` 200 OK reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppBindReply {
    pub socket: String,
    pub data_dir: String,
}

/// A list of schema names, or `"*"`, used inside [`AppRegisterAccess`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum AppRegisterNameList {
    Names(BTreeSet<String>),
    All(String),
}

impl Default for AppRegisterNameList {
    fn default() -> Self {
        Self::Names(BTreeSet::new())
    }
}

/// Access block inside [`AppRegisterRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRegisterAccess {
    #[serde(default)]
    pub read: AppRegisterNameList,
    #[serde(default)]
    pub write: AppRegisterNameList,
    #[serde(default)]
    pub extensions: BTreeSet<String>,
}

/// `POST /api/apps/register` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRegisterRequest {
    pub app: String,
    #[serde(default)]
    pub access: AppRegisterAccess,
    /// Absolute path of `<apps root>/<app>/data`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
}

/// `POST /api/apps/register` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppRegisterReply {
    pub ok: bool,
    pub user_hash: String,
    pub app: String,
}

/// `POST /api/apps/unregister` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppUnregisterRequest {
    pub app: String,
}

/// `POST /api/apps/unregister` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppUnregisterReply {
    pub ok: bool,
    pub user_hash: String,
    pub app: String,
    pub removed: bool,
}

/// `POST /api/apps/declare-schema` (and `/api/databases/{database}/apps/declare-schema`) request body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppDeclareSchemaRequest {
    pub app_id: String,
    pub schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<Value>,
}

/// `POST /api/apps/declare-schema` reply body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppDeclareSchemaReply {
    pub ok: bool,
    pub user_hash: String,
    pub app_id: String,
    pub namespace: String,
    pub schema: String,
    pub schema_name: String,
    pub descriptive_name: Option<String>,
    pub canonical: String,
    pub identity_hash: Option<String>,
    pub definition_id: String,
    pub resolution: DeclareResolution,
    pub bind_eligible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<Value>,
}

/// `POST /api/schemas/seed-system` request body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SeedSystemSchemaRequest {
    pub schema: Value,
    #[serde(default)]
    pub isolated_copy: bool,
}

/// `POST /api/schemas/seed-system` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SeedSystemSchemaReply {
    pub ok: bool,
    pub user_hash: String,
    pub system_seed_schema: String,
    pub source: String,
}

/// `POST /api/schemas/drop` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DropSchemaRequest {
    #[serde(default)]
    pub schema: String,
    #[serde(default)]
    pub owner_app: String,
    #[serde(default)]
    pub must_exist: bool,
}

/// `POST /api/schemas/drop` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DropSchemaReply {
    pub ok: bool,
    pub user_hash: String,
    pub dropped: Vec<String>,
    pub existed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
}

/// `GET /api/system/boot-identity` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BootIdentityReply {
    pub pid: u32,
    pub process_start_ts: u64,
    pub build: String,
    pub restart_cause: String,
}

/// `POST /api/system/prepare-stop` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PrepareStopRequest {
    #[serde(default = "default_prepare_stop_upload")]
    pub upload: bool,
    #[serde(default = "default_prepare_stop_deadline_ms")]
    pub deadline_ms: u64,
    #[serde(default = "default_prepare_stop_hold_ms")]
    pub hold_ms: u64,
}

impl Default for PrepareStopRequest {
    fn default() -> Self {
        Self {
            upload: PREPARE_STOP_DEFAULT_UPLOAD,
            deadline_ms: PREPARE_STOP_DEFAULT_DEADLINE_MS,
            hold_ms: PREPARE_STOP_DEFAULT_HOLD_MS,
        }
    }
}

/// `POST /api/system/prepare-stop` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PrepareStopReply {
    pub head: u64,
    pub acked: u64,
    pub cloud: String,
    pub detail: String,
    pub unavailable: Option<String>,
    pub databases: Vec<Value>,
}

/// `POST /api/system/prepare-stop/cancel` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PrepareStopCancelReply {
    pub holding: bool,
    pub was_holding: bool,
}
