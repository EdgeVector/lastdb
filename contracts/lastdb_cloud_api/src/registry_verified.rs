//! What a reader holds after it verifies a signed list. These types are never sent on the wire;
//! `lastdb app list --json` prints them.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry::{
    Dependencies, InterfaceAccess, KeyRotationRecord, PublisherDelegation, RegistryTarballMeta,
    SignedAppRevocation,
};

/// One release of a signed list as a reader holds it after verification: the fields of its
/// [`AppReleaseStatement`](crate::registry::AppReleaseStatement) with the unsigned row data of its [`ReleaseListEntry`](crate::registry::ReleaseListEntry).
///
/// It is never sent on the wire; `lastdb app list APP --json` prints it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct VerifiedListEntry {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
    pub status: String,
    pub published_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<InterfaceAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<Dependencies>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A signed list as a reader holds it after verification: only the members it verified.
///
/// It is never sent on the wire; `lastdb app list --json` prints it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct VerifiedInterfaceList {
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    pub apps: Vec<VerifiedListEntry>,
    pub releases: Vec<VerifiedListEntry>,
    pub tarballs: BTreeMap<String, RegistryTarballMeta>,
    pub revocations: Vec<SignedAppRevocation>,
    pub key_rotations: Vec<KeyRotationRecord>,
}
