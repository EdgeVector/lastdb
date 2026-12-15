//! Wire DTOs and path constants for the LastDB Cloud App Registry API and the signed static
//! documents it serves: app lists (`/lists/v3/*`) and rank documents (`/rank/v2/*`).
//!
//! The signed static trees are versioned by their own document grammar, in the path, not by
//! [`crate::CLOUD_API_VERSION`]. Within one grammar a document only grows: a reader ignores a
//! member it does not know, and skips a list entry it cannot read or verify.
//!
//! One signature rule covers every signed document and statement here: Ed25519 over
//! `label ‖ 0x00 ‖ SHA-256(bytes)`, where `label` is the document's or statement's `kind` and
//! `bytes` are the exact bytes as sent. A reader verifies those bytes as received and parses them
//! only after the signature holds; it never rebuilds the signed bytes from the fields it knows.

pub use crate::registry_rank::{
    RankDocumentDto, RankLinksDto, RankedAppDto, RankedSchemaDto, RANK_GRAMMAR, RANK_KIND,
    REGISTRY_SIGNED_RANK_PATH_TEMPLATE,
};
pub use crate::registry_statements::{
    AppReleaseStatement, AppTarballStatement, PublisherDelegationStatement, APP_RELEASE_KIND,
};
pub use crate::registry_tarball::{
    RegistryTarballMeta, UploadTarballRequest, UploadTarballResponse, APP_TARBALL_KIND,
    MAX_APP_TARBALL_BYTES, MAX_APP_TARBALL_UNCOMPRESSED_BYTES, REGISTRY_APP_TARBALLS_PATH_TEMPLATE,
};
use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Publish app release endpoint template (`POST`).
pub const REGISTRY_APP_RELEASES_PATH_TEMPLATE: &str = "/v5/apps/{app_id}/releases";
/// Inspect owner app endpoint template (`GET`).
pub const REGISTRY_APP_PATH_TEMPLATE: &str = "/v1/apps/{app_id}";
/// Withdraw app release endpoint template (`POST`).
pub const REGISTRY_APP_WITHDRAW_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/withdraw";
/// Revoke app release or signing key endpoint template (`POST`).
pub const REGISTRY_APP_REVOKE_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/revoke";
/// Registry health endpoint (`GET`).
pub const REGISTRY_HEALTH_PATH: &str = "/v1/health";

/// The grammar of the signed app list. It names the tree (`/lists/v3`); it is not a field.
pub const LIST_GRAMMAR: u32 = 3;
/// The `kind` of a signed app list, and the label of its signature.
pub const LIST_KIND: &str = "registry.list";
/// Atomic public app list and signature (`GET`).
pub const REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/lists/v3/{channel}/api/{api_version}/releases.signed.json";
/// Atomic private app list and signature (`GET`).
pub const REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/lists/v3/private/{prefix}/{channel}/api/{api_version}/releases.signed.json";

fn bundle_key(template: &'static str, channel: &str, api: u32) -> String {
    crate::route::bundle_parts(template)
        .1
        .replace("{api_version}", &api.to_string())
        .replace("{channel}", channel)
}

/// Public list tree relative to the registry origin (`/lists/v3`).
#[must_use]
pub fn list_base_path() -> &'static str {
    crate::route::bundle_parts(REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE).0
}

/// Private list tree for a validated owner prefix.
#[must_use]
pub fn private_list_base_path(prefix: &str) -> String {
    crate::route::bundle_parts(REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE)
        .0
        .replace("{prefix}", prefix)
}

/// Signed list object relative to the list tree or a local directory.
#[must_use]
pub fn release_bundle_path(channel: &str, api: u32) -> String {
    bundle_key(REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE, channel, api)
}

/// Rank tree relative to the registry origin (`/rank/v2`).
#[must_use]
pub fn rank_base_path() -> &'static str {
    crate::route::bundle_parts(REGISTRY_SIGNED_RANK_PATH_TEMPLATE).0
}

/// Signed rank object relative to the rank tree.
#[must_use]
pub fn rank_bundle_path(channel: &str, api: u32) -> String {
    bundle_key(REGISTRY_SIGNED_RANK_PATH_TEMPLATE, channel, api)
}

/// Bounded JSON response byte cap for `registry_api` calls (256 KiB).
pub const MAX_REGISTRY_JSON_BYTES: usize = 262_144;
/// Largest signed list or rank payload a reader accepts (16 MiB).
///
/// A whole list is read in one request, so this bounds a reader's memory. Today's lists hold
/// tens of apps in tens of KiB; an entry with its signed statement is about 2 KiB, so 16 MiB is
/// room for several thousand apps with history. A registry past that shards its list under a
/// new tree, which is an addition, not a break.
pub const MAX_INDEX_OBJECT_BYTES: usize = 16 * 1024 * 1024;
/// Bound for a base64 payload and signature delivered in one atomic object: 4/3 of the
/// payload cap plus 64 KiB.
pub const MAX_SIGNED_INDEX_OBJECT_BYTES: usize = MAX_INDEX_OBJECT_BYTES / 3 * 4 + 65_536;
/// Most entries of `apps` a reader accepts in one list. The byte cap binds first.
pub const MAX_LIST_APPS: usize = 10_000;
/// Most entries of `releases` a reader accepts in one list. The byte cap binds first.
pub const MAX_LIST_RELEASES: usize = 100_000;

/// Detached Ed25519 signature of a signed document.
///
/// `sig` is Ed25519 over `label ‖ 0x00 ‖ SHA-256(payload)`, with `label` the `kind` of the
/// document the reader asked for. `key_id` selects the key among the reader's pinned keys.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct IndexSignatureEnvelope {
    /// Signature algorithm (`"ed25519"`).
    pub alg: String,
    /// Lowercase hex SHA-256 of the 32-byte raw Ed25519 verifying key that signed.
    pub key_id: String,
    /// Lowercase hex SHA-256 of the exact payload bytes.
    pub payload_sha256: String,
    /// Standard base64 64-byte Ed25519 signature over `label ‖ 0x00 ‖ SHA-256(payload)`.
    pub sig: String,
}

/// Either an explicit schema-name-to-definition-id map or `"*"`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum InterfaceSchemaSet {
    Named(BTreeMap<String, String>),
    All(String),
}

impl Default for InterfaceSchemaSet {
    fn default() -> Self {
        Self::Named(BTreeMap::new())
    }
}

impl InterfaceSchemaSet {
    /// The name-to-definition map, or `None` when this side is a wildcard string.
    #[must_use]
    pub fn named(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            Self::Named(map) => Some(map),
            Self::All(_) => None,
        }
    }
}

/// Signed access declaration of an app release.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct InterfaceAccess {
    pub read: InterfaceSchemaSet,
    pub write: InterfaceSchemaSet,
    pub extensions: Vec<String>,
}

/// Dependency declaration: app ids mapped to npm-compatible version ranges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum Dependencies {
    /// App ids mapped to npm-compatible version ranges.
    Ranges(BTreeMap<String, String>),
}

impl Default for Dependencies {
    fn default() -> Self {
        Self::Ranges(BTreeMap::new())
    }
}

/// Domain tag signed by a publisher's root key to authorize a CI delegate key.
pub const PUBLISHER_DELEGATION_KIND: &str = "lastdb:app-publisher-delegation:v1";

/// Root-signed authorization allowing an independent Ed25519 CI key to sign app releases
/// under the account's pinned root `publisher_key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PublisherDelegation {
    /// Canonical standard base64 32-byte Ed25519 verifying key that signs the release.
    pub delegate_key: String,
    /// Optional app id scope restricting which app this delegate key may sign.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    /// Standard base64 64-byte Ed25519 signature by the root `publisher_key` over the
    /// RFC 8785 canonical delegation statement.
    pub root_sig: String,
}

/// Request body for `POST /v5/apps/{app_id}/releases`.
///
/// `statement` is standard base64 of the exact RFC 8785 bytes of an [`AppReleaseStatement`];
/// `publisher_sig` is Ed25519 over `"app.release" ‖ 0x00 ‖ SHA-256(statement bytes)` by
/// `publisher_key`, or by the delegate key the statement's `publisher_delegation` names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PublishAppRequest {
    pub statement: String,
    pub publisher_key: String,
    pub publisher_sig: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/releases`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PublishAppResponse {
    pub status: String,
}

/// Request body for `POST /v1/apps/{app_id}/withdraw`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WithdrawAppRequest {
    pub channel: String,
    pub api_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
}

/// 2xx response body for `POST /v1/apps/{app_id}/withdraw`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct WithdrawAppResponse {
    pub status: String,
}

pub use crate::registry_revocation::{
    AppRevocationStatement, AppRevocationTarget, AppRevocationTargetType, RevokeAppResponse,
    SignedAppRevocation, APP_REVOCATION_KIND,
};
pub use crate::registry_rotation::{
    AppKeyRotationStatement, KeyRotationRecord, RotateAppKeyRequest, RotateAppKeyResponse,
    APP_KEY_ROTATION_KIND, REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE,
};

/// 2xx response body for `GET /v1/health`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RegistryHealthResponse {
    pub environment: String,
    /// Deployed registry commit (full Git SHA).
    pub revision: String,
}

/// Owner metadata block returned by `GET /v1/apps/{app_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OwnerAppMetadata {
    pub account: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    pub publisher_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_prefix: Option<String>,
}

/// One listed interface row returned by `GET /v1/apps/{app_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OwnerAppInterface {
    pub channel: String,
    pub api_version: u32,
    pub app_version: String,
    pub sha: String,
    pub status: String,
    pub published_at: String,
}

/// One mirrored source tarball row returned by `GET /v1/apps/{app_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OwnerAppTarball {
    pub sha: String,
    pub tarball_sha256: String,
    pub size: u64,
    pub uploaded_at: String,
}

/// 2xx response body for `GET /v1/apps/{app_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OwnerAppResponse {
    pub metadata: OwnerAppMetadata,
    #[serde(default)]
    pub interfaces: Vec<OwnerAppInterface>,
    #[serde(default)]
    pub tarballs: Vec<OwnerAppTarball>,
    #[serde(default)]
    pub key_rotations: Vec<KeyRotationRecord>,
    #[serde(default)]
    pub revocations: Vec<SignedAppRevocation>,
}

/// One publisher-signed app release in a signed list.
///
/// `statement` is standard base64 of the exact [`AppReleaseStatement`] bytes the publisher
/// signed. A reader verifies `publisher_sig` over those bytes, then parses them; it skips an
/// entry whose statement does not verify or does not parse, and keeps the rest of the list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReleaseListEntry {
    pub statement: String,
    pub publisher_key: String,
    pub publisher_sig: String,
    pub publisher_account: String,
    pub status: String,
    pub published_at: String,
}

/// The signed app list: the payload of a [`SignedInterfaceListEnvelope`] at
/// `/lists/v3/{channel}/api/{api_version}/releases.signed.json`.
///
/// `kind` is [`LIST_KIND`]. A reader refuses a list whose kind, channel, app API version or
/// environment differs from what it asked for, or whose `expires_at` has passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct VersionedInterfaceListDoc {
    #[cfg_attr(feature = "schema", schemars(extend("const" = LIST_KIND)))]
    pub kind: String,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    pub apps: Vec<ReleaseListEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub releases: Vec<ReleaseListEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tarballs: BTreeMap<String, RegistryTarballMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revocations: Vec<SignedAppRevocation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key_rotations: Vec<KeyRotationRecord>,
}

/// One release of a signed list as a reader holds it after verification: the fields of its
/// [`AppReleaseStatement`] with the unsigned row data of its [`ReleaseListEntry`].
///
/// It is never sent on the wire; `lastdb app list APP --json` prints it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct VerifiedListEntry {
    pub app_id: String,
    pub channel: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub api_version: u32,
    pub lastdb_build: String,
    pub publisher_account: String,
    pub publisher_key: String,
    pub publisher_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
    pub status: String,
    pub published_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<InterfaceAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<Dependencies>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A signed list as a reader holds it after verification: only the members it verified.
///
/// It is never sent on the wire; `lastdb app list --json` prints it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct VerifiedInterfaceList {
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    pub apps: Vec<VerifiedListEntry>,
    pub releases: Vec<VerifiedListEntry>,
    pub tarballs: BTreeMap<String, RegistryTarballMeta>,
    pub revocations: Vec<SignedAppRevocation>,
    pub key_rotations: Vec<KeyRotationRecord>,
}

/// Atomic signed object; `payload` is base64 of the exact signed bytes: an app list
/// (`releases.signed.json`) or a rank document (`rank.signed.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SignedInterfaceListEnvelope {
    /// Base64 of the exact bytes of a [`VersionedInterfaceListDoc`] or a [`RankDocumentDto`].
    pub payload: String,
    pub signature: IndexSignatureEnvelope,
}
