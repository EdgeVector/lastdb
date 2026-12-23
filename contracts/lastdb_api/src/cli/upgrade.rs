//! `lastdb upgrade` CLI `--json` outputs: the outcome of a verb and the `--status` report.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `lastdb upgrade --json` for every verb but `--status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeOutcomeJson {
    /// The exit code of the command.
    pub exit_code: i32,
    pub result: String,
    pub message: String,
}

/// `lastdb upgrade --status --json`. It reads only local files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeStatusJson {
    pub home: String,
    /// The running program pair; null when the home has none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub current: Option<String>,
    /// Whether the running pair has a release record; null when the home has none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<bool>"))]
    pub release_record: Option<bool>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub previous: Option<String>,
    pub configured: bool,
    pub channel: String,
    pub auto: String,
    pub window: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub service_label: Option<String>,
    /// Null when no service job is configured.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<UpgradeStopWindowJson>"))]
    pub stop_window: Option<UpgradeStopWindowJson>,
    /// The sequence of the last verified release list; null when none was fetched.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub list_seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub list_generated_at: Option<String>,
    /// The newest newer release of that list; null when there is none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<UpgradeAvailableJson>"))]
    pub available: Option<UpgradeAvailableJson>,
    /// True while another process holds the upgrade lock.
    pub upgrade_running: bool,
    /// The last line of the upgrade history; null when it is empty.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<UpgradeAttemptJson>"))]
    pub last_attempt: Option<UpgradeAttemptJson>,
    pub rejected: Vec<String>,
    /// The `Upgrade:` line of `lastdb status`.
    pub summary: String,
}

/// The stop window of the service job in [`UpgradeStatusJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeStopWindowJson {
    /// Milliseconds the service manager waits before it kills the node; null is no limit.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub granted_ms: Option<u64>,
    /// Milliseconds a clean stop of the node needs.
    pub needed_ms: u64,
    /// The setting `granted_ms` was read from.
    pub source: String,
}

/// A newer release in the last verified list, in [`UpgradeStatusJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeAvailableJson {
    pub version: String,
    pub published_at: String,
    pub rollout_percent: u64,
    /// Whether this install is inside the rollout share.
    pub in_share: bool,
}

/// One attempt of the upgrade history, in [`UpgradeStatusJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeAttemptJson {
    /// When the attempt started, in milliseconds since the Unix epoch.
    pub started_at_ms: u64,
    /// When the attempt finished, in milliseconds since the Unix epoch; null when the history
    /// line names no finish time.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub finished_at_ms: Option<u64>,
    pub from: String,
    pub to: String,
    pub trigger: String,
    pub result: String,
    pub step: String,
    pub detail: String,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<UpgradeOutcomeJson>();
    let _ = generator.subschema_for::<UpgradeStatusJson>();
}
