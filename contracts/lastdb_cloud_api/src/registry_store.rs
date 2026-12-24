//! Wire DTOs and path constants for signed store documents (`/store/v1/*`).
//!
//! The store document says how each listed app appears in the store: its profile, and the
//! category list the registry keeps. It adds to the app list and never replaces it: an app
//! with no row is still listed, as uncategorized and under its app id.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry_profile::ProfileSkillDto;

macro_rules! store_grammar {
    () => {
        1
    };
}

/// The grammar of the signed store document. It names the tree (`/store/v1`); it is not a
/// field.
pub const STORE_GRAMMAR: u32 = store_grammar!();
/// The `kind` of a signed store document, and the label of its signature.
pub const STORE_KIND: &str = "registry.store";
/// Atomic signed store bundle (`GET`): a `SignedInterfaceListEnvelope` whose payload is the
/// exact bytes of a [`StoreDocumentDto`]. `api_version` is the app API version the document is
/// filed under. This is the object a node and the store page read.
pub const REGISTRY_SIGNED_STORE_PATH_TEMPLATE: &str = concat!(
    "/store/v",
    store_grammar!(),
    "/{channel}/api/{api_version}/store.signed.json"
);

/// Most entries of `categories`.
pub const MAX_STORE_CATEGORIES: usize = 64;
/// Most bytes of a category name.
pub const MAX_STORE_CATEGORY_NAME_BYTES: usize = 40;

/// Store tree relative to the registry origin (`/store/v1`).
#[must_use]
pub fn store_base_path() -> &'static str {
    crate::route::bundle_parts(REGISTRY_SIGNED_STORE_PATH_TEMPLATE).0
}

/// Signed store object relative to the store tree.
#[must_use]
pub fn store_bundle_path(channel: &str, api: u32) -> String {
    crate::route::bundle_parts(REGISTRY_SIGNED_STORE_PATH_TEMPLATE)
        .1
        .replace("{api_version}", &api.to_string())
        .replace("{channel}", channel)
}

/// One category the registry accepts in an app profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StoreCategoryDto {
    /// 1 to 24 lower-case letters, digits or `-`.
    pub id: String,
    /// The name a person reads. Plain text with no control characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("minLength" = 1, "maxLength" = MAX_STORE_CATEGORY_NAME_BYTES))
    )]
    pub name: String,
}

/// One app row inside [`StoreDocumentDto`]: the app's newest profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StoreAppDto {
    pub app_id: String,
    /// Absent when the app has no profile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// An id of `categories`. Absent when the app is uncategorized.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = crate::registry_profile::MAX_PROFILE_TAGS)))]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = crate::registry_profile::MAX_PROFILE_SKILLS)))]
    pub skills: Vec<ProfileSkillDto>,
}

/// Signed store document: the payload of the bundle at
/// `GET /store/v1/{channel}/api/{api_version}/store.signed.json`. `kind` is [`STORE_KIND`].
/// `api_version` is the app API version it is filed under; a reader refuses a document that
/// states another kind, channel, app API version or environment than it asked for, or whose
/// `expires_at` has passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StoreDocumentDto {
    #[cfg_attr(feature = "schema", schemars(extend("const" = STORE_KIND)))]
    pub kind: String,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    /// Every category the registry accepts, in the order the store shows them. No id appears
    /// twice.
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_STORE_CATEGORIES)))]
    pub categories: Vec<StoreCategoryDto>,
    /// One row for each app of the list that has something to show. No app has two rows.
    pub apps: Vec<StoreAppDto>,
}
