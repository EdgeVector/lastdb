//! `lastdb` CLI `--json` outputs of the home and device commands: `setup`, `telemetry status`,
//! `pair`, `share contact` and `share verify-contact`, and the node rows of `lastdb dev`.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `lastdb setup --json`: one result object, also printed when a stage fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetupJson {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<SetupAppJson>"))]
    pub app: Option<SetupAppJson>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<SetupDatabaseJson>"))]
    pub database: Option<SetupDatabaseJson>,
    /// Present only when a stage failed.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SetupErrorJson"))]
    pub error: Option<SetupErrorJson>,
    /// Absent when the home could not be resolved.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub home: Option<String>,
    pub ready: bool,
    pub schema_version: u32,
}

/// The `database` object of [`SetupJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetupDatabaseJson {
    /// What setup did to the service, for example `installed`.
    pub action: String,
    pub build: String,
    pub state: String,
}

/// The state of the `app` object of [`SetupJson`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SetupAppState {
    /// The app stage is running or failed.
    Unverified,
    Ready,
}

/// The `app` object of [`SetupJson`]: `channel` and `revision` are present once it is ready.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetupAppJson {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub channel: Option<String>,
    pub id: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub revision: Option<String>,
    pub state: SetupAppState,
}

/// The `error` object of [`SetupJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetupErrorJson {
    pub code: String,
    pub detail: String,
    pub retry: String,
    /// `home`, `service` or `app`.
    pub stage: String,
}

/// `lastdb telemetry status --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TelemetryStatusJson {
    pub enabled: bool,
    pub source: String,
    pub opt_in_file: String,
    pub opt_in_file_present: bool,
    pub env_var: String,
    pub env_set: bool,
    pub usage: UsageStatusJson,
}

/// The `usage` object of [`TelemetryStatusJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UsageStatusJson {
    pub enabled: bool,
    pub source: String,
    /// Null until one is made.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub install_id: Option<String>,
}

/// The first line of `lastdb pair qr --json`: the code to show the phone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PairQrLineJson {
    pub qr: String,
    pub address: String,
    pub fingerprint: String,
    pub exp_ms: u64,
    pub device_expires_ms: u64,
}

/// The second line of `lastdb pair qr --json`: whether a phone took the code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PairQrDoneJson {
    pub paired: bool,
}

/// `lastdb pair show-code --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PairCodeJson {
    pub payload: String,
}

/// `lastdb pair seal-canary --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PairCanaryJson {
    pub object: String,
}

/// `lastdb share verify-contact`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ShareVerifiedContactJson {
    pub contact_code: String,
    pub node_key: String,
}

/// `lastdb share contact`: the file the contact was written to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareContactJson {
    pub contact: String,
    pub recipient_public_key: String,
}

/// One node of `lastdb dev status --json` (`nodes`), composed by `scripts/dev/session.py`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DevSessionNodeJson {
    pub name: String,
    pub role: String,
    pub home: String,
    pub socket: String,
    pub app_socket: String,
    /// The session database, else the node's default database; null when neither exists.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub database: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub default_database: Option<String>,
    pub running: bool,
    pub ready: bool,
    /// The daemon build; null when the daemon does not answer.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub build: Option<String>,
    /// The LastDB Cloud account the node connected; null on a local session.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub relay_url: Option<String>,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<SetupJson>();
    let _ = generator.subschema_for::<TelemetryStatusJson>();
    let _ = generator.subschema_for::<PairQrLineJson>();
    let _ = generator.subschema_for::<PairQrDoneJson>();
    let _ = generator.subschema_for::<PairCodeJson>();
    let _ = generator.subschema_for::<PairCanaryJson>();
    let _ = generator.subschema_for::<ShareVerifiedContactJson>();
    let _ = generator.subschema_for::<ShareContactJson>();
    let _ = generator.subschema_for::<DevSessionNodeJson>();
}
