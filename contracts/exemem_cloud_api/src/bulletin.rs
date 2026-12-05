//! Encrypted discovery board v1; contract only, with no deployed handler yet.
//!
//! Every Put (including renewal) requires a currently paid ExeMem account and
//! current board/slot authority. The server checks billing; no client claim is
//! accepted. Refuse unpaid Put with HTTP 403 and
//! [`crate::auth::PAID_ACCOUNT_REQUIRED_CODE`]. Payload Get/List require current
//! read authority; slot owners can Get metadata without board-read authority.
//! Delete requires slot ownership, allowing cleanup after payment ends.
//! Account, app and writer identities come from authenticated service context.
//! Revisions, epochs and Unix-millisecond times are canonical decimal JSON strings.
//! Reuse ExeMem signing/encryption; these DTOs do not define a new crypto format.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const BULLETIN_PUT_PATH: &str = "/bulletin/v1/put";
pub const BULLETIN_GET_PATH: &str = "/bulletin/v1/get";
pub const BULLETIN_LIST_PATH: &str = "/bulletin/v1/list";
pub const BULLETIN_DELETE_PATH: &str = "/bulletin/v1/delete";
pub const MAX_BULLETIN_ENVELOPE_BYTES: usize = 32 * 1024;
pub const MAX_BULLETIN_LIFETIME_MS: u64 = 120_000;
pub const MAX_BULLETIN_PAGE_ITEMS: u32 = 16;
pub const MAX_BULLETIN_RESPONSE_BYTES: usize = 256 * 1024;

/// Scope within the authenticated account; an app id alone grants no access.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinScope {
    pub board_id: String,
    pub epoch: String,
}

/// Paid publication or renewal of the caller's allocated slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinPutRequest {
    #[serde(flatten)]
    pub scope: BulletinScope,
    pub slot: String,
    /// Compare-and-swap fence; "0" means an allocated, never-used slot.
    pub expected_revision: String,
    /// Signed absolute expiry, also the request deadline; capped by authority.
    pub expires_at_ms: String,
    /// Base64 of the existing versioned recipient-encrypted envelope (32 KiB cap encoded).
    pub envelope: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinPutResponse {
    pub revision: String,
    pub item_id: String,
}

/// An unexpired item; scope, writer, slot, revision and expiry are crypto-bound.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinItem {
    pub slot: String,
    pub revision: String,
    pub item_id: String,
    pub expires_at_ms: String,
    pub envelope: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinGetRequest {
    #[serde(flatten)]
    pub scope: BulletinScope,
    pub slot: String,
    /// False permits the slot owner to recover its fence without board-read authority.
    pub include_item: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinGetResponse {
    /// Durable fence, retained even when TTL removes the payload.
    pub revision: String,
    /// Whether the current fence records an explicit deletion.
    pub deleted: bool,
    /// Absent for metadata-only requests and expired/deleted/missing payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<BulletinItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinListRequest {
    #[serde(flatten)]
    pub scope: BulletinScope,
    /// Opaque continuation bound to account, app, subject and scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Inclusive range 1..=MAX_BULLETIN_PAGE_ITEMS.
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinListResponse {
    pub items: Vec<BulletinItem>,
    /// May be present even on an empty page; listing is not a membership snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Owner cleanup advances the fence even when no payload remains.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinDeleteRequest {
    #[serde(flatten)]
    pub scope: BulletinScope,
    pub slot: String,
    pub expected_revision: String,
    /// Authenticated absolute request deadline; expired requests cannot change the fence.
    pub expires_at_ms: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BulletinDeleteResponse {
    pub revision: String,
    /// Always true after a successful Delete.
    pub deleted: bool,
}
