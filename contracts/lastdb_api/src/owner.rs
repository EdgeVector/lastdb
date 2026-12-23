//! Owner Socket API types: health, app management, schema admin, identity, and prepare-stop.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::access::AllSchemas;
use crate::databases_req::{DatabasesRetention, IntentCatalogSync};
use crate::define_literal_tag;
use crate::owner_status::StatusDatabaseRow;
use crate::schema_def::{AppDeclareRetention, DatabasesSchema};
use crate::tags::DeclareResolution;
use crate::types::DatabaseName;
#[cfg(feature = "schema")]
use crate::types::Nullable;

define_literal_tag!(const HealthStatusOk = "ok");
define_literal_tag!(const SeedSourceSystem = "system_seed");
define_literal_tag!(const RestartCauseClean = "clean");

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

/// `GET /api/v2/health` 200 OK reply body (raw JSON, no `ok` envelope). A node whose storage
/// requires recovery answers 503 with the error envelope (code busy, message
/// storage_requires_recovery).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HealthOkReply {
    pub status: HealthStatusOk,
    pub api_version: u32,
    pub extensions: Vec<crate::version::Extension>,
    pub instance_id: String,
}

/// `POST /api/v2/apps/bind` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppBindRequest {
    pub app: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
}

/// `POST /api/v2/apps/bind` 200 OK reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppBindReply {
    pub socket: String,
    pub data_dir: String,
}

/// A list of schema names, or `"*"`, used inside [`AppRegisterAccess`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum AppRegisterNameList {
    Names(BTreeSet<String>),
    All(AllSchemas),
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRegisterAccess {
    #[serde(default)]
    pub read: AppRegisterNameList,
    #[serde(default)]
    pub write: AppRegisterNameList,
    #[serde(default)]
    pub extensions: BTreeSet<String>,
}

/// `POST /api/v2/apps/register` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRegisterRequest {
    pub app: String,
    /// The app API version the app's manifest declares. The node keeps it with the
    /// registration and binds only an app whose version is [`crate::APP_API_VERSION`];
    /// any other version is refused with version_mismatch.
    pub app_api_version: u32,
    #[serde(default)]
    pub access: AppRegisterAccess,
    /// Absolute path of `<apps root>/<app>/data`.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Option<String>,
}

/// `POST /api/v2/apps/register` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRegisterReply {
    pub app: String,
}

/// `POST /api/v2/apps/unregister` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppUnregisterRequest {
    pub app: String,
}

/// `POST /api/v2/apps/unregister` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppUnregisterReply {
    pub app: String,
    pub removed: bool,
}

/// `POST /api/v2/apps/declare-schema` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppDeclareSchemaRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub app_id: String,
    pub schema: DatabasesSchema,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "IntentCatalogSync"))]
    pub intent: Option<IntentCatalogSync>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesRetention"))]
    pub retention: Option<DatabasesRetention>,
}

/// `POST /api/v2/apps/declare-schema` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppDeclareSchemaReply {
    pub app_id: String,
    pub namespace: String,
    pub schema: String,
    pub schema_name: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub descriptive_name: Option<String>,
    pub canonical: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub identity_hash: Option<String>,
    pub definition_id: String,
    pub resolution: DeclareResolution,
    pub bind_eligible: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "AppDeclareRetention"))]
    pub retention: Option<AppDeclareRetention>,
}

/// `POST /api/v2/schemas/seed-system` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SeedSystemSchemaRequest {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    /// The schema to seed. owner_app_id must be absent.
    pub schema: DatabasesSchema,
    #[serde(default)]
    pub isolated_copy: bool,
}

/// `POST /api/v2/schemas/seed-system` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SeedSystemSchemaReply {
    pub system_seed_schema: String,
    pub source: SeedSourceSystem,
}

/// `POST /api/v2/schemas/drop` request body: one schema by name, or every schema one app owns.
/// Each branch is closed, so a body that names both, or neither, is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DropSchemaRequest {
    Schema(DropSchemaByName),
    OwnerApp(DropSchemasOfApp),
}

impl DropSchemaRequest {
    /// The database the request names; `None` for the default database.
    #[must_use]
    pub fn database(&self) -> Option<&DatabaseName> {
        match self {
            Self::Schema(by_name) => by_name.database.as_ref(),
            Self::OwnerApp(of_app) => of_app.database.as_ref(),
        }
    }
}

/// Drop one schema by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DropSchemaByName {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    /// The schema to drop.
    pub schema: String,
    /// Refuse with 404 when no schema is installed under that name.
    #[serde(default)]
    pub must_exist: bool,
}

/// Drop every schema one app owns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DropSchemasOfApp {
    /// The database to act on. Omitted: the default database.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    /// The app whose schemas are dropped.
    pub owner_app: String,
    /// Refuse with 404 when the app owns no installed schema.
    #[serde(default)]
    pub must_exist: bool,
}

/// `POST /api/v2/schemas/drop` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DropSchemaReply {
    pub dropped: Vec<String>,
    pub existed: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub owner_app: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub schema: Option<String>,
}

/// `GET /api/v2/system/boot` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BootReply {
    pub pid: u32,
    /// When this job started, in milliseconds since the Unix epoch. A process that restarted
    /// itself in place keeps the time of its first start.
    pub process_start_ms: u64,
    pub build: String,
    pub restart_cause: RestartCauseClean,
}

/// `POST /api/v2/system/prepare-stop` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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

/// `POST /api/v2/system/prepare-stop` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PrepareStopReply {
    pub head: u64,
    pub acked: u64,
    pub cloud: String,
    pub detail: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub unavailable: Option<String>,
    /// The same rows as `status.databases.all`, default first.
    pub databases: Vec<StatusDatabaseRow>,
}

/// `POST /api/v2/system/prepare-stop/cancel` reply body (raw JSON, no `ok` envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PrepareStopCancelReply {
    pub holding: bool,
    pub was_holding: bool,
}
