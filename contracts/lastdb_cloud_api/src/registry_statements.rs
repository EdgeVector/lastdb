//! Statements signed by publisher keys (RFC 8785 JCS bytes).
//!
//! A release statement is sent and listed as its exact bytes; a reader verifies the bytes, then
//! parses them and ignores a member it does not know. The delegation and tarball statements are
//! rebuilt by their readers, so they stay closed.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry::{
    Dependencies, InterfaceAccess, PublisherDelegation, PUBLISHER_DELEGATION_KIND,
};
use crate::registry_tarball::APP_TARBALL_KIND;

/// The `kind` of an app release statement, and the label of its signature.
pub const APP_RELEASE_KIND: &str = "app.release";

/// What a publisher signs for one app release. Every member is signed, `description`
/// included. `kind` is [`APP_RELEASE_KIND`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppReleaseStatement {
    #[cfg_attr(feature = "schema", schemars(extend("const" = APP_RELEASE_KIND)))]
    pub kind: String,
    pub app_id: String,
    pub channel: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub api_version: u32,
    pub lastdb_build: String,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
}

/// Statement signed by a root publisher key to authorize a CI delegate key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PublisherDelegationStatement {
    pub kind: String,
    pub publisher_key: String,
    pub delegate_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

impl PublisherDelegationStatement {
    /// Build the v1 delegation statement for `publisher_key` → `delegate_key`.
    #[must_use]
    pub fn v1(publisher_key: &str, delegate_key: &str, app_id: Option<&str>) -> Self {
        Self {
            kind: PUBLISHER_DELEGATION_KIND.to_owned(),
            publisher_key: publisher_key.to_owned(),
            delegate_key: delegate_key.to_owned(),
            app_id: app_id.map(str::to_owned),
        }
    }
}

/// Statement signed by a publisher (or delegate) for a mirrored source tarball.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppTarballStatement {
    pub kind: String,
    pub app_id: String,
    pub sha: String,
    pub tarball_sha256: String,
    pub size: u64,
}

impl AppTarballStatement {
    /// Build the v1 tarball statement.
    #[must_use]
    pub fn v1(app_id: &str, sha: &str, tarball_sha256: &str, size: u64) -> Self {
        Self {
            kind: APP_TARBALL_KIND.to_owned(),
            app_id: app_id.to_owned(),
            sha: sha.to_owned(),
            tarball_sha256: tarball_sha256.to_owned(),
            size,
        }
    }
}
