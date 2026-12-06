//! Wire DTOs and path constants for the Exemem App Registry API and signed static
//! app interface lists (`v1/lists/*`) and rank documents (`v1/rank/*`).

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Publish app release endpoint (`POST`).
pub const REGISTRY_APPS_PATH: &str = "/v1/apps";
/// Inspect owner app endpoint template (`GET`).
pub const REGISTRY_APP_PATH_TEMPLATE: &str = "/v1/apps/{app_id}";
/// Withdraw app release endpoint template (`POST`).
pub const REGISTRY_APP_WITHDRAW_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/withdraw";
/// Upload immutable source tarball endpoint template (`POST`).
pub const REGISTRY_APP_TARBALLS_PATH_TEMPLATE: &str = "/v1/apps/{app_id}/tarballs";
/// Registry health endpoint (`GET`).
pub const REGISTRY_HEALTH_PATH: &str = "/v1/health";
/// Signed public app interface list path template (`GET`, paired with `.sig`).
pub const REGISTRY_LIST_PATH_TEMPLATE: &str = "/v1/lists/{channel}/api/{api_version}.json";
/// Signed private app interface list path template (`GET`, paired with `.sig`).
pub const REGISTRY_PRIVATE_LIST_PATH_TEMPLATE: &str =
    "/v1/lists/private/{prefix}/{channel}/api/{api_version}.json";
/// Public versioned release projection (`GET`, paired with `.sig`).
pub const REGISTRY_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/v1/lists/{channel}/api/{api_version}/releases.json";
/// Private versioned release projection (`GET`, paired with `.sig`).
pub const REGISTRY_PRIVATE_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/v1/lists/private/{prefix}/{channel}/api/{api_version}/releases.json";
/// Atomic public versioned catalogue and signature (`GET`).
pub const REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/v1/lists/{channel}/api/{api_version}/releases.signed.json";
/// Atomic private versioned catalogue and signature (`GET`).
pub const REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE: &str =
    "/v1/lists/private/{prefix}/{channel}/api/{api_version}/releases.signed.json";
/// Signed schema/app dependency rank document path template (`GET`, paired with `.sig`).
pub const REGISTRY_RANK_PATH_TEMPLATE: &str = "/v1/rank/{channel}/api/{api_version}.json";

/// Bounded JSON response byte cap for `registry_api` calls (256 KiB).
pub const MAX_REGISTRY_JSON_BYTES: usize = 262_144;
/// Bounded object byte cap for signed list and rank documents (2 MiB).
pub const MAX_INDEX_OBJECT_BYTES: usize = 2_097_152;
/// Supported signed interface list grammar version.
pub const INTERFACE_LIST_VERSION: u32 = 1;
/// Versioned release-history catalogue grammar.
pub const INTERFACE_RELEASE_LIST_VERSION: u32 = 2;
/// Bound for a base64 catalogue and signature delivered in one atomic object.
pub const MAX_SIGNED_INDEX_OBJECT_BYTES: usize = 3_145_728;
/// Largest gzipped source tarball mirrored by the registry (5 MiB).
pub const MAX_APP_TARBALL_BYTES: usize = 5 * 1024 * 1024;
/// Largest uncompressed source tree accepted inside a mirrored tarball (32 MiB).
pub const MAX_APP_TARBALL_UNCOMPRESSED_BYTES: usize = 32 * 1024 * 1024;
/// Supported signed rank document grammar version.
pub const RANK_DOCUMENT_VERSION: u32 = 1;

/// Detached KMS Ed25519 signature envelope (`.json.sig`) authenticating signed index,
/// rank, and node release objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct IndexSignatureEnvelope {
    /// Signature algorithm (`"ed25519"`).
    pub alg: String,
    /// SHA-256 hex digest of the 32-byte raw Ed25519 verifying key.
    pub key_id: String,
    /// SHA-256 hex digest of the exact signed JSON bytes.
    pub payload_sha256: String,
    /// Standard base64 64-byte Ed25519 signature over `payload_sha256` ASCII bytes.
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

/// Signed access declaration carried in publish requests and interface listings.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InterfaceAccess {
    pub read: InterfaceSchemaSet,
    pub write: InterfaceSchemaSet,
    pub extensions: Vec<String>,
}

/// Dependency declaration, retaining the exact historical signature shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum Dependencies {
    /// Historical app ids without version requirements.
    Legacy(Vec<String>),
    /// App ids mapped to npm-compatible version ranges.
    Ranges(BTreeMap<String, String>),
}

impl Default for Dependencies {
    fn default() -> Self {
        Self::Legacy(Vec::new())
    }
}

/// Domain tag signed by a publisher's root key to authorize a CI delegate key.
pub const PUBLISHER_DELEGATION_KIND: &str = "lastdb:app-publisher-delegation:v1";
/// Domain tag signed by a publisher (or authorized delegate) for a mirrored source tarball.
pub const APP_TARBALL_KIND: &str = "lastdb:app-tarball:v1";

/// Root-signed authorization allowing an independent Ed25519 CI key to sign app listings
/// under the account's pinned root `publisher_key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PublisherDelegation {
    /// Canonical standard base64 32-byte Ed25519 verifying key that signs the listing.
    pub delegate_key: String,
    /// Optional app id scope restricting which app this delegate key may sign.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    /// Standard base64 64-byte Ed25519 signature by the root `publisher_key` over the
    /// RFC 8785 canonical delegation statement.
    pub root_sig: String,
}

/// Request body for `POST /v1/apps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PublishAppRequest {
    pub app_id: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub channel: String,
    pub api_version: u32,
    pub lastdb_build: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<InterfaceAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_format_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default)]
    pub dependencies: Dependencies,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
    pub publisher_key: String,
    pub publisher_sig: String,
}

/// 2xx response body for `POST /v1/apps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PublishAppResponse {
    pub status: String,
}

/// Request body for `POST /v1/apps/{app_id}/withdraw`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct WithdrawAppRequest {
    pub channel: String,
    pub api_version: u32,
}

/// 2xx response body for `POST /v1/apps/{app_id}/withdraw`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct WithdrawAppResponse {
    pub status: String,
}

/// Request body for `POST /v1/apps/{app_id}/tarballs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
pub struct RegistryTarballMeta {
    pub sha256: String,
    pub size: u64,
    pub publisher_key: String,
    pub publisher_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
}

/// 2xx response body for `GET /v1/health`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RegistryHealthResponse {
    pub environment: String,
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

/// 2xx response body for `GET /v1/apps/{app_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OwnerAppResponse {
    pub metadata: OwnerAppMetadata,
    #[serde(default)]
    pub interfaces: Vec<OwnerAppInterface>,
}

/// One publisher-signed release, parameterized by the dependency wire grammar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RegistryReleaseEntry_{D}"))]
#[serde(bound(deserialize = "D: Deserialize<'de>"))]
pub struct RegistryReleaseEntry<D> {
    pub app_id: String,
    pub channel: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub api_version: u32,
    pub lastdb_build: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_format_version: Option<u32>,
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
    pub dependencies: Option<D>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}

/// Legacy list entries retain array-shaped dependency declarations.
pub type InterfaceListEntry = RegistryReleaseEntry<Vec<String>>;
/// Versioned catalogue entries also accept npm range maps.
pub type VersionedInterfaceListEntry = RegistryReleaseEntry<Dependencies>;

/// Signed app interface list served at `GET /v1/lists/{channel}/api/{api_version}.json`
/// and `GET /v1/lists/private/{prefix}/{channel}/api/{api_version}.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RegistryListDoc_{E}"))]
#[serde(bound(deserialize = "E: Deserialize<'de>"))]
pub struct RegistryListDoc<E> {
    pub list_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    pub seq: u64,
    pub apps: Vec<E>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub releases: Vec<E>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tarballs: BTreeMap<String, RegistryTarballMeta>,
}

/// Legacy response grammar; it never emits npm range maps.
pub type InterfaceListDoc = RegistryListDoc<InterfaceListEntry>;
/// Versioned release catalogue grammar, authenticated as an atomic envelope.
pub type VersionedInterfaceListDoc = RegistryListDoc<VersionedInterfaceListEntry>;

/// Atomic signed catalogue object; payload is base64 of exact list bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SignedInterfaceListEnvelope {
    /// Base64 of the exact bytes of a [`VersionedInterfaceListDoc`].
    pub payload: String,
    pub signature: IndexSignatureEnvelope,
}

// Producers emit every counter, and the published schema keeps them required.
// The reader is lenient: a missing counter reads as zero (see the `Deserialize`
// impl), so a producer that drops a legacy counter cannot make every client
// fail to parse the whole rank document.
/// Link counts in a signed rank document.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RankLinksDto {
    /// Legacy wire counter for deployed readers. Current producers always emit zero.
    pub dependency: u64,
    pub reader_writer: u64,
    pub adoption: u64,
    /// Schema-owner opted-in indexer links. Historical signed ranks omit this counter.
    #[serde(default)]
    pub indexer: u64,
}

impl<'de> Deserialize<'de> for RankLinksDto {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            #[serde(default)]
            dependency: u64,
            #[serde(default)]
            reader_writer: u64,
            #[serde(default)]
            adoption: u64,
            #[serde(default)]
            indexer: u64,
        }
        let wire = Wire::deserialize(deserializer)?;
        Ok(Self {
            dependency: wire.dependency,
            reader_writer: wire.reader_writer,
            adoption: wire.adoption,
            indexer: wire.indexer,
        })
    }
}

/// One ranked app row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RankedAppDto {
    pub app_id: String,
    pub score: u64,
    pub links: RankLinksDto,
}

/// One ranked schema row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RankedSchemaDto {
    pub name: String,
    pub definition_hash: String,
    pub score: u64,
    pub links: RankLinksDto,
    pub apps: Vec<String>,
}

/// Signed rank document served at `GET /v1/rank/{channel}/api/{api_version}.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RankDocumentDto {
    pub rank_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub seq: u64,
    pub apps: Vec<RankedAppDto>,
    pub schemas: Vec<RankedSchemaDto>,
}
