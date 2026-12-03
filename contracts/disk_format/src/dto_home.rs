//! Canonical on-disk DTOs for home-level sidecar JSON files:
//! `databases/registry.json`, `app-grants.json`, `cloud-credentials.json`,
//! `private-lists.json`, and managed app `receipt.json`.

use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RegistryEntryFile {
    pub id: String,
    pub name: Option<String>,
    pub read_key: RegistryReadKeyFile,
    pub relay: Option<String>,
}

/// Owned and received database registry at `<home>/databases/registry.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    pub read: StoredSchemasFile,
    pub write: StoredSchemasFile,
    pub extensions: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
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

/// Installed managed app receipt at `<apps_root>/<app_id>/<version>/receipt.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
    pub listing: Value,
}
