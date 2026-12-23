//! App root key rotation (`app.key-rotation`), signed by the old and the new key.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Rotate app root publisher key endpoint template (`POST`).
pub const REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE: &str =
    cloud_path!("/apps/{app_id}/key-rotations");
/// The `kind` of a key rotation statement, and the label of both its signatures.
pub const APP_KEY_ROTATION_KIND: &str = "app.key-rotation";

/// What the old and the new root publisher key both sign to move an app to the new key.
///
/// `version` counts the rotations of one app: the first is 1, and each next one is one more
/// than the last. A reader keeps the rotation with the highest version it can verify.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppKeyRotationStatement {
    #[cfg_attr(feature = "schema", schemars(extend("const" = APP_KEY_ROTATION_KIND)))]
    pub kind: String,
    pub app_id: String,
    pub old_publisher_key: String,
    pub new_publisher_key: String,
    pub version: u64,
}

/// A key rotation as sent and listed.
///
/// `statement` is standard base64 of the exact RFC 8785 bytes of an
/// [`AppKeyRotationStatement`]. `old_sig` and `new_sig` are Ed25519 over
/// `"app.key-rotation" ‖ 0x00 ‖ SHA-256(statement bytes)` by the old and the new key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct KeyRotationRecord {
    pub statement: String,
    pub old_sig: String,
    pub new_sig: String,
    pub rotated_at: String,
}

/// Request body for `POST /v5/apps/{app_id}/key-rotations`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RotateAppKeyRequest {
    pub statement: String,
    pub old_sig: String,
    pub new_sig: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/key-rotations`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RotateAppKeyResponse {
    pub app_id: String,
    pub key_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotated_at: Option<String>,
}

/// Read a list of key rotations and leave out each member that is not a [`KeyRotationRecord`],
/// such as a rotation of the earlier grammar that the owner reply at `/v5/apps/{app_id}` still
/// carries for released builds.
pub(crate) fn readable_rotations<'de, D>(
    deserializer: D,
) -> Result<Vec<KeyRotationRecord>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let members = Vec::<crate::decode::Readable<KeyRotationRecord>>::deserialize(deserializer)?;
    Ok(members
        .into_iter()
        .filter_map(crate::decode::Readable::into_read)
        .collect())
}
