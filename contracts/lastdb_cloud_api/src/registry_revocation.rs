//! Root-signed app revocation DTOs (`lastdb:app-revocation:v1`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Domain tag signed by an app owner's root publisher key to revoke a broken
/// release or a compromised delegate/publisher key.
pub const APP_REVOCATION_KIND: &str = "lastdb:app-revocation:v1";

/// Target kind named inside a signed app revocation statement.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename_all = "snake_case"))]
pub enum AppRevocationTargetType {
    /// Revoke one published `app_version`.
    Version,
    /// Revoke one exact git commit `sha`.
    Sha,
    /// Revoke all releases signed by one delegated CI `delegate_key`.
    DelegateKey,
    /// Revoke all releases signed under one compromised root `publisher_key`.
    PublisherKey,
    /// A future selector, retained verbatim for signature verification and fail-closed enforcement.
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown(String),
}

impl AppRevocationTargetType {
    /// Wire string representation of this revocation target kind.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Version => "version",
            Self::Sha => "sha",
            Self::DelegateKey => "delegate_key",
            Self::PublisherKey => "publisher_key",
            Self::Unknown(value) => value,
        }
    }
}

impl From<String> for AppRevocationTargetType {
    fn from(value: String) -> Self {
        match value.as_str() {
            "version" => Self::Version,
            "sha" => Self::Sha,
            "delegate_key" => Self::DelegateKey,
            "publisher_key" => Self::PublisherKey,
            _ => Self::Unknown(value),
        }
    }
}

impl Serialize for AppRevocationTargetType {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for AppRevocationTargetType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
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

/// A signed list retains unknown selector names for verification. An authenticated unknown
/// selector blocks the publisher's affected app. Malformed statements still refuse the list.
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
