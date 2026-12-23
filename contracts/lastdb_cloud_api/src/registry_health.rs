//! Wire DTOs and path constants for signed app health documents (`/health/v1/*`).
//!
//! The registry computes a deterministic, privacy-safe health and ecosystem score per listed
//! public app from registry signals only (signing, freshness, dependency health, and
//! ecosystem links). No user tracking or node telemetry enters the document. A reader shows
//! the overall score and the short reasons; the weights live only in the registry.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! health_grammar {
    () => {
        1
    };
}

/// The grammar of the signed health document. It names the tree (`/health/v1`); it is not a
/// field.
pub const HEALTH_GRAMMAR: u32 = health_grammar!();
/// The `kind` of a signed health document, and the label of its signature.
pub const HEALTH_KIND: &str = "registry.health";
/// Atomic signed health bundle (`GET`): a `SignedInterfaceListEnvelope` whose payload is the
/// exact bytes of a [`HealthDocumentDto`]. `api_version` is the app API version the document is
/// filed under. This is the object a node or website reads.
pub const REGISTRY_SIGNED_HEALTH_PATH_TEMPLATE: &str = concat!(
    "/health/v",
    health_grammar!(),
    "/{channel}/api/{api_version}/health.signed.json"
);

/// Health tree relative to the registry origin (`/health/v1`).
#[must_use]
pub fn health_base_path() -> &'static str {
    crate::route::bundle_parts(REGISTRY_SIGNED_HEALTH_PATH_TEMPLATE).0
}

/// Signed health object relative to the health tree.
#[must_use]
pub fn health_bundle_path(channel: &str, api: u32) -> String {
    crate::route::bundle_parts(REGISTRY_SIGNED_HEALTH_PATH_TEMPLATE)
        .1
        .replace("{api_version}", &api.to_string())
        .replace("{channel}", channel)
}

/// Most reason strings on one app row.
pub const MAX_HEALTH_REASONS: usize = 8;
/// Most bytes of one reason.
pub const MAX_HEALTH_REASON_BYTES: usize = 200;

/// Per-signal scores inside one [`HealthAppDto`]. Each is 0–100.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct HealthSignalsDto {
    /// Signing, tarball, and publisher-key health for the listed release.
    pub signing: u32,
    /// How recently the listed release was published or updated.
    pub freshness: u32,
    /// Whether declared dependencies resolve to listed, unrevoked apps.
    pub dependencies: u32,
    /// Dependency, schema, and recommendation pull in the catalog.
    pub ecosystem: u32,
}

/// One app row inside [`HealthDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct HealthAppDto {
    pub app_id: String,
    /// Overall health score from 0 to 100. Weighted blend of [`HealthSignalsDto`].
    #[cfg_attr(feature = "schema", schemars(extend("maximum" = 100)))]
    pub score: u32,
    pub signals: HealthSignalsDto,
    /// Short registry-written reasons, strongest first. Plain text with no control characters.
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_HEALTH_REASONS)))]
    pub reasons: Vec<String>,
}

/// Signed health document: the payload of the bundle at
/// `GET /health/v1/{channel}/api/{api_version}/health.signed.json`. `kind` is [`HEALTH_KIND`].
/// `api_version` is the app API version it is filed under; a reader refuses a document that
/// states another kind, channel, app API version or environment than it asked for, or whose
/// `expires_at` has passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct HealthDocumentDto {
    #[cfg_attr(feature = "schema", schemars(extend("const" = HEALTH_KIND)))]
    pub kind: String,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    /// One row per listed public app. No app has two rows. Highest score first.
    pub apps: Vec<HealthAppDto>,
}
