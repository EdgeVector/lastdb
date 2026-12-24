//! The app profile: how an app appears in the store (`POST /v5/apps/{app_id}/profile`).
//!
//! A profile belongs to the app, not to one release. The publisher signs it with the key that
//! signs the app's releases, and the registry keeps the newest one. A release statement, a list
//! and an install do not carry it, so a node never needs it to install an app.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::registry::PublisherDelegation;

/// The `kind` of an app profile statement, and the label of its signature.
pub const APP_PROFILE_KIND: &str = "app.profile";
/// Publish or replace the profile of an owned app (`POST`).
pub const REGISTRY_APP_PROFILE_PATH_TEMPLATE: &str = cloud_path!("/apps/{app_id}/profile");

/// Most bytes of `display_name`.
pub const MAX_PROFILE_DISPLAY_NAME_BYTES: usize = 80;
/// Most entries of `tags`.
pub const MAX_PROFILE_TAGS: usize = 5;
/// Most bytes of one tag or of a category id. Both are lower-case letters, digits and `-`.
pub const MAX_PROFILE_TOKEN_BYTES: usize = 24;
/// Most entries of `skills`.
pub const MAX_PROFILE_SKILLS: usize = 32;
/// Most bytes of a skill name.
pub const MAX_PROFILE_SKILL_NAME_BYTES: usize = 64;
/// Most bytes of a skill description.
pub const MAX_PROFILE_SKILL_DESCRIPTION_BYTES: usize = 1024;

/// One agent skill an app ships, as the store shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ProfileSkillDto {
    #[cfg_attr(
        feature = "schema",
        schemars(extend("minLength" = 1, "maxLength" = MAX_PROFILE_SKILL_NAME_BYTES))
    )]
    pub name: String,
    /// Plain text with no control characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("maxLength" = MAX_PROFILE_SKILL_DESCRIPTION_BYTES))
    )]
    pub description: String,
}

/// What a publisher signs to say how an app appears in the store. Every member is signed.
/// `kind` is [`APP_PROFILE_KIND`]. The members come from the app manifest: `display_name`,
/// `category` and `tags` from its `metadata`, `skills` from its `skills`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppProfileStatement {
    #[cfg_attr(feature = "schema", schemars(extend("const" = APP_PROFILE_KIND)))]
    pub kind: String,
    pub app_id: String,
    /// Plain text with no control characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("minLength" = 1, "maxLength" = MAX_PROFILE_DISPLAY_NAME_BYTES))
    )]
    pub display_name: String,
    /// One category id from the list the registry publishes in the store document. The registry
    /// refuses an id it does not list. An app without one shows as uncategorized.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    /// Sorted, no duplicates. Each is 1 to [`MAX_PROFILE_TOKEN_BYTES`] lower-case letters,
    /// digits or `-`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_PROFILE_TAGS)))]
    pub tags: Vec<String>,
    /// Sorted by name, no duplicate names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_PROFILE_SKILLS)))]
    pub skills: Vec<ProfileSkillDto>,
    /// Present when a delegate key signs, as in a release statement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<PublisherDelegation>,
}

/// Request body for `POST /v5/apps/{app_id}/profile`.
///
/// `statement` is standard base64 of the exact RFC 8785 bytes of an [`AppProfileStatement`];
/// `publisher_sig` is Ed25519 over `"app.profile" ‖ 0x00 ‖ SHA-256(statement bytes)` by
/// `publisher_key`, or by the delegate key the statement's `publisher_delegation` names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PublishProfileRequest {
    pub statement: String,
    pub publisher_key: String,
    pub publisher_sig: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/profile`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PublishProfileResponse {
    /// `stored` when the registry kept the profile.
    pub status: String,
}

/// Whether `token` is a valid tag or category id.
#[must_use]
pub fn valid_profile_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= MAX_PROFILE_TOKEN_BYTES
        && token
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}
