//! The app API version this node serves, and the build version.
//!
//! Canonical values live in [`lastdb_api::version`].

use serde::Deserialize;

pub use lastdb_api::version::APP_API_VERSION;

pub fn build_version() -> &'static str {
    env!("FOLDDB_BUILD_VERSION")
}

/// Cross-build `GET /app/v6/version` (and `/app/version`) discovery payload.
/// Accepts the pre-`a20f5c97` `node_key` field alias and ignores extra members
/// (`capabilities`, `extensions`) from older or newer daemons.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DiscoveredAppVersion {
    pub app_api_version: u32,
    #[serde(default, alias = "node_key")]
    pub signer: String,
    pub build: String,
}
