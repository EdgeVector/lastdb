//! `lastdb app` CLI `--json` outputs about installed apps: `skills`, `dev-install` and
//! `remove`.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// One agent skill an app declares in its manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSkillJson {
    pub name: String,
    /// `skills/<name>/SKILL.md` inside the app's source.
    pub path: String,
    pub description: String,
}

/// The skills of one app: `lastdb app skills list <app> --json`, and each element of the
/// array `lastdb app skills list --json` prints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSkillsJson {
    pub app_id: String,
    pub app_version: String,
    pub sha: String,
    pub skills: Vec<AppSkillJson>,
}

/// `lastdb app skills show --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSkillShowJson {
    pub app_id: String,
    pub app_version: String,
    /// The skill's folder; null for a skill read from a sandbox export.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub directory: Option<String>,
    pub markdown: String,
    pub sha: String,
    pub skill: AppSkillJson,
}

/// `lastdb app dev-install`: a checkout installed on a node of a `lastdb dev` session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppDevInstallJson {
    pub app: String,
    pub schemas: Vec<String>,
    /// The app's own data folder.
    pub data: String,
}

/// `lastdb app remove`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRemoveJson {
    pub app: String,
    pub state: String,
    /// `removed`, `absent` or `not_removed`.
    pub grant: String,
    /// `removed`, `kept` or `absent`.
    pub data: String,
    pub commands_removed: Vec<String>,
    /// Present when the grant was not removed because the node is not running.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub message: Option<String>,
    /// Absent, like `uninstall_ran` and `post_install_steps_covered`, when the app files were
    /// already gone.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub post_install_stopped: Option<bool>,
    /// The `uninstall` steps that ran; null when none ran.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<AppRemoveStepsJson>"))]
    pub uninstall_ran: Option<Option<AppRemoveStepsJson>>,
    /// The `post_install` steps of each version, which the uninstall or the owner's
    /// `--post-install-stopped` covered.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<AppRemoveStepsJson>"))]
    pub post_install_steps_covered: Option<Vec<AppRemoveStepsJson>>,
}

/// The steps of one app version in [`AppRemoveJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRemoveStepsJson {
    pub sha: String,
    /// Each step as its argv joined by spaces.
    pub steps: Vec<String>,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<AppSkillsJson>();
    let _ = generator.subschema_for::<AppSkillShowJson>();
    let _ = generator.subschema_for::<AppDevInstallJson>();
    let _ = generator.subschema_for::<AppRemoveJson>();
}
