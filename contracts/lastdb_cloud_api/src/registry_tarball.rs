//! Wire DTOs and constants for mirrored app source tarballs (`POST /v1/apps/{app_id}/tarballs`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry::PublisherDelegation;

/// Upload immutable source tarball endpoint template (`POST`).
pub const REGISTRY_APP_TARBALLS_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/tarballs";
/// Largest gzipped source tarball mirrored by the registry (5 MiB).
pub const MAX_APP_TARBALL_BYTES: usize = 5 * 1024 * 1024;
/// Largest uncompressed source tree accepted inside a mirrored tarball (32 MiB).
pub const MAX_APP_TARBALL_UNCOMPRESSED_BYTES: usize = 32 * 1024 * 1024;
/// Domain tag signed by a publisher (or authorized delegate) for a mirrored source tarball.
pub const APP_TARBALL_KIND: &str = "lastdb:app-tarball:v1";

/// Request body for `POST /v1/apps/{app_id}/tarballs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UploadTarballRequest {
    pub sha: String,
    pub tarball_b64: String,
    pub tarball_sha256: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    pub publisher_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
    pub publisher_sig: String,
}

/// 2xx response body for `POST /v1/apps/{app_id}/tarballs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UploadTarballResponse {
    pub app_id: String,
    pub sha: String,
    pub tarball_sha256: String,
    pub size: u64,
    pub status: String,
}

/// Publisher-signed source tarball metadata projected at top-level `tarballs`
/// on `list_version: 2` (`releases.signed.json`), keyed by `"<app_id>@<sha>"`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RegistryTarballMeta {
    pub sha256: String,
    pub size: u64,
    pub publisher_key: String,
    pub publisher_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
}
