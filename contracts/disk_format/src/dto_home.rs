//! Canonical on-disk DTOs for home-level sidecar JSON files:
//! `databases/registry.json`, `app-grants.json`, `cloud-credentials.json`,
//! `private-lists.json`, and managed app `receipt.json`.

use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Read-key source in `<home>/databases/registry.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum RegistryReadKeyFile {
    Derived,
    Given {
        key: String,
        owner: String,
        link: String,
    },
}

/// One database row in `<home>/databases/registry.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryEntryFile {
    pub id: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub name: Option<String>,
    pub read_key: RegistryReadKeyFile,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub relay: Option<String>,
}

/// Owned and received database registry at `<home>/databases/registry.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseRegistryFile {
    pub format: u32,
    pub default_id: String,
    pub databases: Vec<RegistryEntryFile>,
}

/// Either an explicit schema-name set or `"*"` inside `<home>/app-grants.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum StoredSchemasFile {
    Names(BTreeSet<String>),
    All(String),
}

/// One installed-app grant row in `<home>/app-grants.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredAppGrantFile {
    /// The app API version the app registered with.
    pub app_api_version: u32,
    pub read: StoredSchemasFile,
    pub write: StoredSchemasFile,
    pub extensions: BTreeSet<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub data: Option<String>,
}

/// Installed-app grants catalog at `<home>/app-grants.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppGrantsCatalogFile {
    pub version: u32,
    pub apps: BTreeMap<String, StoredAppGrantFile>,
}

/// Saved cloud connection metadata inside `<home>/cloud-credentials.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SavedCloudConnectionFile {
    pub account_id: String,
    pub source_home: String,
    pub environment: String,
    pub endpoint: String,
}

/// Cloud credentials file at `<home>/cloud-credentials.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SavedCloudCredentialsFile {
    pub api_url: String,
    pub api_key: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SavedCloudConnectionFile"))]
    pub connection: Option<SavedCloudConnectionFile>,
}

/// Private registry list prefix catalog at `<apps_root>/private-lists.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PrivateListsFile {
    pub version: u32,
    pub lists: BTreeMap<String, String>,
}

/// Schema access map or `"*"` inside [`ManagedAccessFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum ManagedSchemaSetFile {
    Named(BTreeMap<String, String>),
    All(String),
}

/// Signed access declaration embedded inside [`ManagedListingFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ManagedAccessFile {
    pub read: ManagedSchemaSetFile,
    pub write: ManagedSchemaSetFile,
    pub extensions: Vec<String>,
}

/// Dependency declaration stored inside [`ManagedListingFile`]: app ids mapped to
/// npm-compatible version ranges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum ManagedDependenciesFile {
    /// App ids mapped to npm-compatible version ranges.
    Ranges(BTreeMap<String, String>),
}

/// Root-signed publisher delegation stored inside [`ManagedListingFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ManagedPublisherDelegationFile {
    pub delegate_key: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub app_id: Option<String>,
    pub root_sig: String,
}

/// Publisher-signed listing record embedded inside [`ManagedAppReceiptFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ManagedListingFile {
    pub app_id: String,
    pub channel: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub api_version: u32,
    pub lastdb_build: String,
    pub publisher_account: String,
    pub publisher_key: String,
    pub publisher_sig: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ManagedPublisherDelegationFile"))]
    pub publisher_delegation: Option<ManagedPublisherDelegationFile>,
    pub status: String,
    pub published_at: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub audience: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ManagedAccessFile"))]
    pub access: Option<ManagedAccessFile>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ManagedDependenciesFile"))]
    pub dependencies: Option<ManagedDependenciesFile>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub indexers: Option<Vec<String>>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub indexer: Option<bool>,
}

/// Installed managed app receipt at
/// `<apps_root>/<app_id>/versions/<sha>-<ts>/lastdb-app-install.json`. This is the one
/// receipt type: every reader and writer of the file uses it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ManagedAppReceiptFile {
    pub app_id: String,
    pub sha: String,
    pub version: String,
    pub channel: String,
    pub index: String,
    pub trust: String,
    pub publisher: String,
    pub consent_hash: String,
    pub inactive: bool,
    pub installed_at: String,
    pub listing: ManagedListingFile,
}

/// One app rollback record in `<apps_root>/dependency-transaction.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DependencyTransactionEntryFile {
    pub app: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "std::path::PathBuf"))]
    pub current: Option<std::path::PathBuf>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "std::path::PathBuf"))]
    pub previous: Option<std::path::PathBuf>,
    pub commands: Vec<(std::path::PathBuf, Option<std::path::PathBuf>)>,
    pub stage: std::path::PathBuf,
}

/// Cached signed registry list envelope under `$XDG_STATE_HOME/lastdb-app-registry/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredRegistryListFile {
    pub payload_sha256: String,
    pub bytes: Vec<u8>,
    pub signature: Vec<u8>,
}

/// Credentials-recovery registration intent at `<home>/.native_backup_registration.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NativeBackupRegistrationFile {
    pub version: u32,
    pub account_id: String,
    pub environment: String,
    pub device_id: String,
    pub registration_attempted: bool,
}

/// Write-once Origin App attribution record at `<home>/origin-app.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OriginAppFile {
    pub app_id: String,
    pub recorded_at: u64,
}

/// Entry kind recorded inside [`TarballManifestEntryFile`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TarballEntryKindFile {
    File,
    Dir,
    Symlink,
}

/// One unpacked file, directory, or symlink entry inside [`TarballManifestFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TarballManifestEntryFile {
    pub path: String,
    pub kind: TarballEntryKindFile,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub sha256: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub target: Option<String>,
    pub executable: bool,
}

/// Unpacked source tarball or local-checkout integrity receipt at
/// `<apps_root>/<app_id>/versions/<sha>-<ts>/.lastdb-tarball-manifest.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TarballManifestFile {
    pub sha: String,
    pub tarball_sha256: String,
    pub entries: Vec<TarballManifestEntryFile>,
}

/// One agent skill of an installed app inside [`AgentSkillsFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AgentSkillFile {
    pub name: String,
    /// `skills/<name>/SKILL.md` inside the app's source.
    pub path: String,
    pub description: String,
    pub markdown: String,
}

/// The agent skills an installed app version declares, at
/// `<apps_root>/<app_id>/versions/<sha>-<ts>/agent-skills.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AgentSkillsFile {
    pub app_id: String,
    pub app_version: String,
    pub sha: String,
    pub skills: Vec<AgentSkillFile>,
}

/// The pairing session of a device that shows a pairing code, at `<home>/log-sync/pairing-session`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PairingSessionFile {
    pub v: u32,
    /// The session's X25519 secret, 64 lowercase hex characters.
    pub secret: String,
    /// The mailbox object address, lowercase hex.
    pub address: String,
    pub exp_ms: u64,
}
