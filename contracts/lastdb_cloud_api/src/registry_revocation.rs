//! Root-signed app revocation DTOs (`lastdb:app-revocation:v1`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Domain tag signed by an app owner's root publisher key to revoke a broken
/// release or a compromised delegate/publisher key.
pub const APP_REVOCATION_KIND: &str = "lastdb:app-revocation:v1";

/// Target kind named inside a signed app revocation statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum AppRevocationTargetType {
    /// Revoke one published `app_version`.
    Version,
    /// Revoke one exact git commit `sha`.
    Sha,
    /// Revoke all releases signed by one delegated CI `delegate_key`.
    DelegateKey,
    /// Revoke all releases signed under one compromised root `publisher_key`.
    PublisherKey,
}

impl AppRevocationTargetType {
    /// Wire string representation of this revocation target kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::Sha => "sha",
            Self::DelegateKey => "delegate_key",
            Self::PublisherKey => "publisher_key",
        }
    }
}

/// Target selector inside [`AppRevocationStatement`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRevocationTarget {
    #[serde(rename = "type")]
    pub target_type: AppRevocationTargetType,
    pub value: String,
}

/// Canonical RFC 8785 statement signed by an owner's root publisher key to
/// revoke a broken app release or a compromised signing key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRevocationStatement {
    pub kind: String,
    pub app_id: String,
    pub channel: String,
    pub api_version: u32,
    pub target: AppRevocationTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub revoked_at: String,
}

/// Revocations stay closed: a reader rebuilds the statement bytes to verify it, and a list that
/// carries a revocation this build cannot read is refused as a whole rather than read without
/// it. A new revocation form goes in a new list tree.
///
/// Root-signed revocation statement carried in `POST /v5/apps/{app_id}/revoke`
/// and in top-level `revocations` of signed app lists.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SignedAppRevocation {
    pub statement: AppRevocationStatement,
    pub signer_key: String,
    pub sig: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/revoke`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RevokeAppResponse {
    pub status: String,
}
