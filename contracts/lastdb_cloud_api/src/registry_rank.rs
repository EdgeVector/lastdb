//! Wire DTOs and path constants for signed app/schema rank documents (`v1/rank/*`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Atomic signed rank bundle (`GET`): a `SignedInterfaceListEnvelope` whose payload is
/// the exact bytes of a [`RankDocumentDto`]. `api_version` is the app API version the
/// rank is filed under. This is the object a node reads.
pub const REGISTRY_SIGNED_RANK_PATH_TEMPLATE: &str =
    "/v1/rank/{channel}/api/{api_version}/rank.signed.json";
/// Signed schema/app dependency rank document path template (`GET`, paired with `.sig`).
pub const REGISTRY_RANK_PATH_TEMPLATE: &str = "/v1/rank/{channel}/api/{api_version}.json";
/// Supported signed rank document grammar version.
pub const RANK_DOCUMENT_VERSION: u32 = 1;

/// Link counts in a signed rank document. Every counter is required.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankLinksDto {
    /// Always zero. Dependencies give no rank.
    pub dependency: u64,
    pub reader_writer: u64,
    pub adoption: u64,
    /// Schema-owner opted-in indexer links.
    pub indexer: u64,
}

/// One ranked app row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankedAppDto {
    pub app_id: String,
    pub score: u64,
    pub links: RankLinksDto,
}

/// One ranked schema row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankedSchemaDto {
    pub name: String,
    pub definition_hash: String,
    pub score: u64,
    pub links: RankLinksDto,
    pub apps: Vec<String>,
}

/// Signed rank document: the payload of the bundle at
/// `GET /v1/rank/{channel}/api/{api_version}/rank.signed.json`. `api_version` is the
/// app API version it is filed under; a reader refuses a document that states
/// another one than it asked for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankDocumentDto {
    pub rank_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub seq: u64,
    pub apps: Vec<RankedAppDto>,
    pub schemas: Vec<RankedSchemaDto>,
}
