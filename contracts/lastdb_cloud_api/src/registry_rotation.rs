//! Root-signed app key-rotation DTOs (`lastdb:app-key-rotation:v1`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Rotate app root publisher key endpoint template (`POST`).
pub const REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/rotate-key";
/// Domain tag signed by the old root publisher key to authorize a rotation to a new key.
pub const APP_KEY_ROTATION_KIND: &str = "lastdb:app-key-rotation:v1";

/// Canonical RFC 8785 statement signed by `old_publisher_key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppKeyRotationStatement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub app_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_publisher_key: Option<String>,
    pub new_publisher_key: String,
}

/// Root-signed key-rotation link projected in top-level `key_rotations` on `list_version: 2` catalogues.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SignedAppKeyRotation {
    pub app_id: String,
    pub old_publisher_key: String,
    pub new_publisher_key: String,
    pub statement: AppKeyRotationStatement,
    pub old_sig: String,
    pub rotated_at: String,
}

/// Request body for `POST /v1/apps/{app_id}/rotate-key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RotateAppKeyRequest {
    pub kind: String,
    pub old_publisher_key: String,
    pub new_publisher_key: String,
    pub old_sig: String,
}

/// 2xx response body for `POST /v1/apps/{app_id}/rotate-key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RotateAppKeyResponse {
    pub app_id: String,
    pub key_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotated_at: Option<String>,
}
