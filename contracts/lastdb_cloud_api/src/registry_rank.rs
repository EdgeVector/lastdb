//! Wire DTOs and path constants for signed app/schema rank documents (`/rank/v2/*`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! rank_grammar {
    () => {
        2
    };
}

/// The grammar of the signed rank document. It names the tree (`/rank/v2`); it is not a field.
pub const RANK_GRAMMAR: u32 = rank_grammar!();
/// The `kind` of a signed rank document, and the label of its signature.
pub const RANK_KIND: &str = "registry.rank";
/// Atomic signed rank bundle (`GET`): a `SignedInterfaceListEnvelope` whose payload is
/// the exact bytes of a [`RankDocumentDto`]. `api_version` is the app API version the
/// rank is filed under. This is the object a node reads.
pub const REGISTRY_SIGNED_RANK_PATH_TEMPLATE: &str = concat!(
    "/rank/v",
    rank_grammar!(),
    "/{channel}/api/{api_version}/rank.signed.json"
);

/// Link counts in a signed rank document. Every counter is required.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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

/// Signed rank document: the payload of the bundle at
/// `GET /rank/v2/{channel}/api/{api_version}/rank.signed.json`. `kind` is [`RANK_KIND`].
/// `api_version` is the app API version it is filed under; a reader refuses a document that
/// states another kind, channel, app API version or environment than it asked for, or whose
/// `expires_at` has passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RankDocumentDto {
    #[cfg_attr(feature = "schema", schemars(extend("const" = RANK_KIND)))]
    pub kind: String,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    pub apps: Vec<RankedAppDto>,
    pub schemas: Vec<RankedSchemaDto>,
}
