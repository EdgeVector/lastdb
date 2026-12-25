//! The local machine contract: the environment the launcher gives an app process, and the
//! app manifest (`lastdb-app.json`) a developer writes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::access::ManifestAccess;
use crate::schema_def::DatabasesSchema;
use crate::tags::OnlyTrue;

/// The environment variables the launcher sets for an app process. The serialized names
/// are the variable names. The launcher builds this value and sets exactly its variables:
/// the first five always, the others only in the case each one names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct LaunchEnvironment {
    /// Selected node home directory. Location only; app permissions still use the capability socket.
    pub lastdb_home: String,
    /// Absolute path of the per-app capability socket (/tmp/lastdb-app-<uuid>/<N>) bound via POST /api/v2/apps/bind, or <LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock when the daemon is unavailable or the app is unbound.
    pub lastdb_socket_path: String,
    /// The app id from the installed receipt, set on launches and registered lifecycle steps (probe, post_install). The app sends it as the X-LastDB-App header. POST /api/v2/apps/register echoes the app id it was sent, and install sends this id.
    pub lastdb_app: String,
    /// The app data directory, <apps root>/<app>/data. It stays in place across an upgrade and a launch. The grant records this path at install.
    pub lastdb_app_data: String,
    /// Temporary directory the launcher creates at LASTDB_APP_DATA/tmp.
    pub tmpdir: String,
    /// Set only for an app that declares the app_bind extension: the socket a `lastdb app run` inside the app sends POST /app/v6/x/app_bind to.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub lastdb_launcher_socket_path: Option<String>,
    /// Set with LASTDB_LAUNCHER_SOCKET_PATH: the name of the launcher directory under /tmp that the node registered for this launch. An app_bind call sends it as launcher_dir.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub lastdb_launcher_dir: Option<String>,
    /// Set only for an app with declared dependencies: a JSON object of app id to the reply of POST /api/v2/apps/bind (socket and data_dir) for each dependency, bound with that dependency's own grant.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub lastdb_bound_app_sockets: Option<String>,
    /// Set to 1 only when the launcher runs the app inside its sandbox. A hint for the app; the node never trusts it.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub lastdb_in_app_sandbox: Option<String>,
}

impl LaunchEnvironment {
    pub const LASTDB_HOME: &'static str = "LASTDB_HOME";
    pub const LASTDB_SOCKET_PATH: &'static str = "LASTDB_SOCKET_PATH";
    pub const LASTDB_APP: &'static str = "LASTDB_APP";
    pub const LASTDB_APP_DATA: &'static str = "LASTDB_APP_DATA";
    pub const TMPDIR: &'static str = "TMPDIR";
    pub const LASTDB_LAUNCHER_SOCKET_PATH: &'static str = "LASTDB_LAUNCHER_SOCKET_PATH";
    pub const LASTDB_LAUNCHER_DIR: &'static str = "LASTDB_LAUNCHER_DIR";
    pub const LASTDB_BOUND_APP_SOCKETS: &'static str = "LASTDB_BOUND_APP_SOCKETS";
    pub const LASTDB_IN_APP_SANDBOX: &'static str = "LASTDB_IN_APP_SANDBOX";

    /// Every variable name, in declaration order.
    pub const NAMES: &'static [&'static str] = &[
        Self::LASTDB_HOME,
        Self::LASTDB_SOCKET_PATH,
        Self::LASTDB_APP,
        Self::LASTDB_APP_DATA,
        Self::TMPDIR,
        Self::LASTDB_LAUNCHER_SOCKET_PATH,
        Self::LASTDB_LAUNCHER_DIR,
        Self::LASTDB_BOUND_APP_SOCKETS,
        Self::LASTDB_IN_APP_SANDBOX,
    ];

    /// The `(name, value)` pairs to set on a child process, in declaration order. A variable
    /// this value does not hold is not in the list.
    #[must_use]
    pub fn vars(&self) -> Vec<(&'static str, &str)> {
        let mut vars = vec![
            (Self::LASTDB_HOME, self.lastdb_home.as_str()),
            (Self::LASTDB_SOCKET_PATH, self.lastdb_socket_path.as_str()),
            (Self::LASTDB_APP, self.lastdb_app.as_str()),
            (Self::LASTDB_APP_DATA, self.lastdb_app_data.as_str()),
            (Self::TMPDIR, self.tmpdir.as_str()),
        ];
        let optional = [
            (
                Self::LASTDB_LAUNCHER_SOCKET_PATH,
                &self.lastdb_launcher_socket_path,
            ),
            (Self::LASTDB_LAUNCHER_DIR, &self.lastdb_launcher_dir),
            (
                Self::LASTDB_BOUND_APP_SOCKETS,
                &self.lastdb_bound_app_sockets,
            ),
            (Self::LASTDB_IN_APP_SANDBOX, &self.lastdb_in_app_sandbox),
        ];
        for (name, value) in optional {
            if let Some(value) = value {
                vars.push((name, value.as_str()));
            }
        }
        vars
    }
}

/// Who may install an app from the registry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum AppAudience {
    #[default]
    Public,
    Private,
    /// An audience from a newer manifest. It confers no right to install or publish.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

impl AppAudience {
    /// Only recognized audiences can appear in a new listing.
    #[must_use]
    pub const fn listing_name(self) -> Option<&'static str> {
        match self {
            Self::Public => Some("public"),
            Self::Private => Some("private"),
            Self::Unknown => None,
        }
    }
}

/// What a person sees about an app.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppMetadata {
    pub display_name: String,
    pub description: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub homepage_url: Option<String>,
    /// The store category: one id from the category list of the app registry. `lastdb app
    /// publish` sends it in the app profile, and the registry refuses an id it does not list.
    /// A node does not read it.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub category: Option<String>,
    /// Up to 5 store tags, each 1 to 24 lower-case letters, digits or `-`. `lastdb app
    /// publish` sends them in the app profile. A node does not read them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Links to the app's native apps, at most one for each platform. `lastdb app publish`
    /// sends them in the app profile, so the publisher signs where each one points. A node
    /// does not read them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_apps: Vec<NativeAppLink>,
}

/// A link to a native app of an app: its page in a platform's store, or its download.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct NativeAppLink {
    /// One platform id from the list of the app registry, for example `ios` or `macos`.
    pub platform: String,
    /// An `https://` address.
    pub url: String,
}

/// How the launcher starts the app's long-running process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRun {
    /// The program that runs the entrypoint, for example `bun` or `command`.
    pub runtime: String,
    /// Path of the entrypoint inside the app source tree.
    pub entrypoint: String,
}

const fn default_step_timeout_ms() -> u64 {
    30_000
}

fn default_accept_exit() -> Vec<i32> {
    vec![0]
}

/// One command an install runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct InstallStep {
    /// The program and its arguments. No shell runs it.
    pub argv: Vec<String>,
    /// Milliseconds before the step is stopped, from 1000 to 600000. Default 30000.
    #[serde(default = "default_step_timeout_ms")]
    pub timeout_ms: u64,
    /// Exit codes that count as success. Default `[0]`.
    #[serde(default = "default_accept_exit")]
    pub accept_exit: Vec<i32>,
}

/// One command an install links onto the PATH.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BackgroundCommand {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
}

/// The install plan of an app.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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

/// The install plan the owner consents to: the manifest's `install` block and the app ids
/// whose commands the app runs (`uses`). Its JSON form is `uses` next to the fields of the
/// `install` block; the consent hash covers that form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct InstallPlan {
    pub uses: Vec<String>,
    #[serde(flatten)]
    pub install: AppInstall,
}

impl std::ops::Deref for InstallPlan {
    type Target = AppInstall;
    fn deref(&self) -> &AppInstall {
        &self.install
    }
}

/// One skill an app ships for agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSkill {
    /// Path of the skill file inside the app source tree.
    pub path: String,
    pub description: String,
}

/// The app manifest, `lastdb-app.json`. A key this build does not know is ignored, so a newer
/// manifest still installs on an older node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppManifest {
    pub app_id: String,
    /// The app's semantic version.
    pub version: String,
    /// The app API version the app is built against. It must be [`crate::APP_API_VERSION`].
    pub app_api_version: u32,
    /// The git URL of the app source.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub source: Option<String>,
    #[serde(default)]
    pub audience: AppAudience,
    pub metadata: AppMetadata,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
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
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OnlyTrue"))]
    pub indexer: Option<OnlyTrue>,
    /// App ids whose commands this app runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uses: Vec<String>,
}
