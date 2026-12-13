//! Rows of a shared database under `metadata/signed-log:` that the node writes from its own
//! types: the owner's relay list and device heads, and the kept reply of a grant request.
//!
//! The signed entries a node keeps verbatim (`share/cited/birth`, `share/inbox/*`) are values
//! of the mutation log contract, not of this one; [`crate::stored`] names them.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// One relay of the owner's list: an element of the `share/relays` row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRelayRow {
    pub url: String,
}

/// The newest entry of one owner device: an element of the `share/heads` row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareHeadRow {
    /// 64 lowercase hex characters.
    pub device_id: String,
    pub writer_seq: u64,
    /// 64 lowercase hex characters.
    pub entry_hash: String,
}

/// The role a grant gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum GrantRoleRow {
    Read,
    Submit,
    Write,
}

/// The signed grant a request produced, kept so a retry of the request answers the same.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GrantOperationGrantRow {
    pub user_hash: String,
    pub database_id: String,
    /// 64 lowercase hex characters.
    pub entry_hash: String,
    pub writer_seq: u64,
    pub role: GrantRoleRow,
    pub until_ms: u64,
    pub period_ms: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub renew_until_ms: Option<u64>,
}

/// One grant request by its idempotency key, stored under
/// `metadata/signed-log:operation/grant/<sha256(scope)>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GrantOperationRow {
    /// SHA-256 of the request, lowercase hex.
    pub request_hash: String,
    pub grant: GrantOperationGrantRow,
}
