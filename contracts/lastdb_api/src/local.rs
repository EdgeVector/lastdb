//! The local machine contract: the environment the launcher gives an app process, and the
//! app manifest (`lastdb-app.json`) a developer writes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::access::ManifestAccess;
use crate::schema_def::DatabasesSchema;
use crate::tags::OnlyTrue;

/// The environment variables the launcher sets for an app process. The serialized names
/// are the variable names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields, rename_all = "SCREAMING_SNAKE_CASE")]
pub struct LaunchEnvironment {
    /// Selected node home directory. Location only; app permissions still use the capability socket.
    pub lastdb_home: String,
    /// Absolute path of the per-app capability socket (/tmp/lastdb-app-<uuid>/<N>) bound via POST /api/apps/bind, or <LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock when the daemon is unavailable or the app is unbound.
    pub lastdb_socket_path: String,
    /// The app id from the installed receipt, set on launches and registered lifecycle steps (probe, post_install). The app sends it as the X-LastDB-App header. POST /api/apps/register echoes the app id it was sent, and install sends this id.
    pub lastdb_app: String,
    /// The app data directory, <apps root>/<app>/data. It stays in place across an upgrade and a launch. The grant records this path at install.
    pub lastdb_app_data: String,
    /// Temporary directory the launcher creates at LASTDB_APP_DATA/tmp.
    pub tmpdir: String,
}

impl LaunchEnvironment {
    /// Every variable name, in declaration order.
    pub const NAMES: &'static [&'static str] = &[
        "LASTDB_HOME",
        "LASTDB_SOCKET_PATH",
        "LASTDB_APP",
        "LASTDB_APP_DATA",
        "TMPDIR",
    ];

    /// `(name, value)` pairs in declaration order, to set on a child process.
    #[must_use]
    pub fn vars(&self) -> [(&'static str, &str); 5] {
        [
            ("LASTDB_HOME", self.lastdb_home.as_str()),
            ("LASTDB_SOCKET_PATH", self.lastdb_socket_path.as_str()),
            ("LASTDB_APP", self.lastdb_app.as_str()),
            ("LASTDB_APP_DATA", self.lastdb_app_data.as_str()),
            ("TMPDIR", self.tmpdir.as_str()),
        ]
    }
}

/// Who may install an app from the registry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AppAudience {
    #[default]
    Public,
    Private,
}

/// What a person sees about an app.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppMetadata {
    pub display_name: String,
    pub description: String,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub homepage_url: Option<String>,
}

/// How the launcher starts the app's long-running process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRun {
    /// The program that runs the entrypoint, for example `bun` or `command`.
    pub runtime: String,
    /// Path of the entrypoint inside the app source tree.
    pub entrypoint: String,
}

const fn default_step_timeout_s() -> u64 {
    30
}

fn default_accept_exit() -> Vec<i32> {
    vec![0]
}

/// One command an install runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InstallStep {
    /// The program and its arguments. No shell runs it.
    pub argv: Vec<String>,
    /// Seconds before the step is stopped. Default 30.
    #[serde(default = "default_step_timeout_s")]
    pub timeout_s: u64,
    /// Exit codes that count as success. Default `[0]`.
    #[serde(default = "default_accept_exit")]
    pub accept_exit: Vec<i32>,
}

/// One command an install links onto the PATH.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InstallLink {
    /// Path of the executable inside the app source tree.
    pub source: String,
    /// The command name. A reserved system or LastDB command name is refused.
    pub command: String,
}

/// A follower process the launcher keeps running after install. It names one of the app's
/// own link commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackgroundCommand {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
}

/// The install plan of an app.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppInstall {
    /// Steps that run before the links are made.
    #[serde(default)]
    pub prepare: Vec<InstallStep>,
    /// Steps that run after the links are made.
    #[serde(default)]
    pub post_install: Vec<InstallStep>,
    /// Steps that stop what post_install started. They run before a removal deletes anything.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uninstall: Vec<InstallStep>,
    /// At least one step that proves the install works.
    pub probe: Vec<InstallStep>,
    /// At least one command link.
    pub links: Vec<InstallLink>,
    /// Programs that must be on the PATH.
    #[serde(default)]
    pub requires: Vec<String>,
    /// At most 4 follower processes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<BackgroundCommand>,
}

/// One skill an app ships for agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppSkill {
    /// Path of the skill file inside the app source tree.
    pub path: String,
    pub description: String,
}

/// The app manifest, `lastdb-app.json`. Unknown keys are refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppManifest {
    pub app_id: String,
    /// The app's semantic version.
    pub version: String,
    /// The app API version the app is built against. It must be [`crate::APP_API_VERSION`].
    pub app_api_version: u32,
    /// The git URL of the app source.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub source: Option<String>,
    #[serde(default)]
    pub audience: AppAudience,
    pub metadata: AppMetadata,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "AppRun"))]
    pub run: Option<AppRun>,
    pub install: AppInstall,
    pub access: ManifestAccess,
    /// The schemas the app declares, in the stored list form.
    #[serde(default)]
    pub schemas: Vec<DatabasesSchema>,
    /// Skill name to skill.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub skills: BTreeMap<String, AppSkill>,
    /// App id to the npm-style version range of a sibling app this app depends on.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dependencies: BTreeMap<String, String>,
    /// The surfaces the app serves to other apps, for example `http`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contract_surfaces: Vec<String>,
    /// App ids of the apps that index this app's records.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexers: Vec<String>,
    /// Present (and true) when this app is an indexer.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "OnlyTrue"))]
    pub indexer: Option<OnlyTrue>,
    /// App ids whose commands this app runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uses: Vec<String>,
}
