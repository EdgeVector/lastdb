//! Canonical `POST /app/v6/x/app_bind` request and reply DTOs.

use serde::{Deserialize, Serialize};

/// `POST /app/v6/x/app_bind` request body.
///
/// Requires the `"app_bind"` extension on the calling app's grant. Binds a per-app capability
/// socket for an already-registered target app (`app`), optionally scoped to `database`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppBindExtensionRequest {
    /// Registered target app id to bind a socket for.
    pub app: String,
    /// Optional database id or alias to scope the target app socket to.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    /// Optional launcher session directory name (`lastdb-launched-<32hex>`) under `/tmp`.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub launcher_dir: Option<String>,
}

/// `POST /app/v6/x/app_bind` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppBindExtensionReply {
    /// Absolute path to the bound capability Unix socket for the target app.
    pub socket: String,
    /// Absolute path to the target app's data directory (scoped to `database` if set).
    pub data_dir: String,
}
