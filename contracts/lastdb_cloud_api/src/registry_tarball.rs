//! Wire DTOs and constants for mirrored app source tarballs (`POST /v5/apps/{app_id}/tarballs`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry::PublisherDelegation;

/// Upload immutable source tarball endpoint template (`POST`).
pub const REGISTRY_APP_TARBALLS_PATH_TEMPLATE: &str = cloud_path!("/apps/{app_id}/tarballs");
/// Largest gzipped source tarball mirrored by the registry (5 MiB).
pub const MAX_APP_TARBALL_BYTES: usize = 5 * 1024 * 1024;
/// Largest uncompressed source tree accepted inside a mirrored tarball (32 MiB).
pub const MAX_APP_TARBALL_UNCOMPRESSED_BYTES: usize = 32 * 1024 * 1024;
/// Domain tag signed by a publisher (or authorized delegate) for a mirrored source tarball.
pub const APP_TARBALL_KIND: &str = "lastdb:app-tarball:v1";

/// Omission selects the publisher default. A present audience must name a visibility.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum TarballAudience {
    Public,
    Private,
}

impl TryFrom<&str> for TarballAudience {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "public" => Ok(Self::Public),
            "private" => Ok(Self::Private),
            _ => Err("tarball audience must be public or private".to_owned()),
        }
    }
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

fn tarball_size<'de, D: serde::Deserializer<'de>>(de: D) -> Result<u64, D::Error> {
    let size = u64::deserialize(de)?;
    if (1..=MAX_APP_TARBALL_BYTES as u64).contains(&size) {
        Ok(size)
    } else {
        Err(serde::de::Error::custom(
            "tarball size outside the allowed range",
        ))
    }
}

/// Request body for `POST /v5/apps/{app_id}/tarballs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UploadTarballRequest {
    #[cfg_attr(feature = "schema", schemars(extend("pattern" = "^[0-9a-f]{40}$")))]
    pub sha: String,
    #[cfg_attr(feature = "schema", schemars(extend("minLength" = 1)))]
    pub tarball_b64: String,
    #[cfg_attr(feature = "schema", schemars(extend("pattern" = "^[0-9a-f]{64}$")))]
    pub tarball_sha256: String,
    #[serde(deserialize_with = "tarball_size")]
    #[cfg_attr(feature = "schema", schemars(with = "u64", extend("minimum" = 1, "maximum" = MAX_APP_TARBALL_BYTES)))]
    pub size: u64,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "TarballAudience"))]
    pub audience: Option<TarballAudience>,
    pub publisher_key: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "PublisherDelegation"))]
    pub publisher_delegation: Option<PublisherDelegation>,
    pub publisher_sig: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/tarballs`.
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
