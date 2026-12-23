//! Wire DTOs and path constants for signed app recommendation documents (`/recommend/v1/*`).
//!
//! The registry decides which apps go together and how strongly. A reader only joins the
//! document with the apps installed on its own machine, so the registry can change its rule
//! without a new reader.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! recommend_grammar {
    () => {
        1
    };
}

/// The grammar of the signed recommendation document. It names the tree (`/recommend/v1`); it
/// is not a field.
pub const RECOMMEND_GRAMMAR: u32 = recommend_grammar!();
/// The `kind` of a signed recommendation document, and the label of its signature.
pub const RECOMMEND_KIND: &str = "registry.recommend";
/// Atomic signed recommendation bundle (`GET`): a `SignedInterfaceListEnvelope` whose payload
/// is the exact bytes of a [`RecommendDocumentDto`]. `api_version` is the app API version the
/// document is filed under. This is the object a node reads.
pub const REGISTRY_SIGNED_RECOMMEND_PATH_TEMPLATE: &str = concat!(
    "/recommend/v",
    recommend_grammar!(),
    "/{channel}/api/{api_version}/recommend.signed.json"
);

/// Most entries of `related` in one app row.
pub const MAX_RELATED_APPS: usize = 32;
/// Most bytes of one `reason`.
pub const MAX_RECOMMEND_REASON_BYTES: usize = 200;

/// One app that goes with the app of its row in a [`RecommendDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RelatedAppDto {
    pub app_id: String,
    /// How strongly the registry relates the two apps. A reader adds the scores of one app
    /// across the rows it uses and shows the highest sum first. The number has no other meaning.
    pub score: u64,
    /// One short sentence, written by the registry, that says why the apps go together. Plain
    /// text with no control characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("minLength" = 1, "maxLength" = MAX_RECOMMEND_REASON_BYTES))
    )]
    pub reason: String,
}

/// One app row inside [`RecommendDocumentDto`]: the apps that go with `app_id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecommendAppDto {
    pub app_id: String,
    /// Strongest first. No entry names the row's own app, and no app appears twice.
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_RELATED_APPS)))]
    pub related: Vec<RelatedAppDto>,
}

/// Signed recommendation document: the payload of the bundle at
/// `GET /recommend/v1/{channel}/api/{api_version}/recommend.signed.json`. `kind` is
/// [`RECOMMEND_KIND`]. `api_version` is the app API version it is filed under; a reader refuses
/// a document that states another kind, channel, app API version or environment than it asked
/// for, or whose `expires_at` has passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecommendDocumentDto {
    #[cfg_attr(feature = "schema", schemars(extend("const" = RECOMMEND_KIND)))]
    pub kind: String,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    /// One row for each app that has related apps. No app has two rows.
    pub apps: Vec<RecommendAppDto>,
}
