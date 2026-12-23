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
#[serde(tag = "source", rename_all = "snake_case")]
pub enum RegistryReadKeyFile {
    /// The node seed derives the read key (a database this node's identity created).
    Derived,
    /// A share link gave the read key.
    Given {
        /// The read key, 64 lower-case hex digits.
        key: String,
        /// The owner's node key, 64 lower-case hex digits.
        owner: String,
        /// The share link the key came by: a share link v2 (`lastdb-read-v2.`,
        /// `portable_formats::share_link`). Its database, owner and key equal this row's.
        link: String,
    },
}

/// One database row in `<home>/databases/registry.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
pub struct AppGrantsCatalogFile {
    pub version: u32,
    pub apps: BTreeMap<String, StoredAppGrantFile>,
}

/// Saved cloud connection metadata inside `<home>/cloud-credentials.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SavedCloudConnectionFile {
    pub account_id: String,
    pub source_home: String,
    pub environment: String,
    pub endpoint: String,
}

/// Cloud credentials file at `<home>/cloud-credentials.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
pub struct PrivateListsFile {
    pub version: u32,
    pub lists: BTreeMap<String, String>,
}

/// One app rollback record in `<apps_root>/dependency-transaction.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
pub struct StoredRegistryListFile {
    pub payload_sha256: String,
    pub bytes: Vec<u8>,
    pub signature: Vec<u8>,
}

/// Credentials-recovery registration intent at `<home>/.native_backup_registration.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NativeBackupRegistrationFile {
    pub version: u32,
    pub account_id: String,
    pub environment: String,
    pub cloud_device: String,
    pub registration_attempted: bool,
}

/// Write-once Origin App attribution record at `<home>/origin-app.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OriginAppFile {
    pub app_id: String,
    // Seconds since the Unix epoch. A plain comment: a doc comment is a schema
    // description, and it would change the disk format manifest and so the home format.
    pub recorded_at: u64,
}

/// Entry kind recorded inside [`TarballManifestEntryFile`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TarballEntryKindFile {
    File,
    Dir,
    Symlink,
}

read_stored_enum!(TarballEntryKindFile, "tarball entry kind", {
    "file" => File,
    "dir" => Dir,
    "symlink" => Symlink,
});

/// One unpacked file, directory, or symlink entry inside [`TarballManifestFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct TarballManifestEntryFile {
    pub path: String,
    pub kind: TarballEntryKindFile,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub blob_id: Option<String>,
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
pub struct TarballManifestFile {
    pub sha: String,
    pub tarball_sha256: String,
    pub entries: Vec<TarballManifestEntryFile>,
}

/// One agent skill of an installed app inside [`AgentSkillsFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
pub struct AgentSkillsFile {
    pub app_id: String,
    pub app_version: String,
    pub sha: String,
    pub skills: Vec<AgentSkillFile>,
}

/// The pairing session of a device that shows a pairing code, at `<home>/log-sync/pairing-session`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PairingSessionFile {
    pub v: u32,
    /// The session's X25519 secret, 64 lowercase hex characters.
    pub secret: String,
    /// The mailbox object address, lowercase hex.
    pub address: String,
    pub exp_ms: u64,
}
