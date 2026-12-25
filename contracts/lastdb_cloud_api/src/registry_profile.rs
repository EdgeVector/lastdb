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

/// Most entries of `native_apps`.
pub const MAX_PROFILE_NATIVE_APPS: usize = 8;
/// Most bytes of the address of a native-app link.
pub const MAX_PROFILE_URL_BYTES: usize = 512;

/// One link to a native app of the app, as the store shows it: its page in a platform's
/// store, or its download. The publisher signs where it points. The registry does not read
/// or check the bytes behind it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NativeAppLinkDto {
    /// One platform id from the list the registry accepts, for example `ios` or `macos`. The
    /// registry refuses an id it does not list.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("minLength" = 1, "maxLength" = MAX_PROFILE_TOKEN_BYTES))
    )]
    pub platform: String,
    /// An `https://` address with no spaces or control characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("maxLength" = MAX_PROFILE_URL_BYTES))
    )]
    pub url: String,
}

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
/// `category`, `tags` and `native_apps` from its `metadata`, `skills` from its `skills`.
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
    /// Sorted by platform, one for each platform ([`valid_native_apps`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = MAX_PROFILE_NATIVE_APPS)))]
    pub native_apps: Vec<NativeAppLinkDto>,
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

/// Whether `links` is a valid `native_apps` list: at most [`MAX_PROFILE_NATIVE_APPS`] links,
/// sorted by platform with one for each platform, each platform a valid id and each address
/// `https://` text of at most [`MAX_PROFILE_URL_BYTES`] bytes with no space or control
/// character.
#[must_use]
pub fn valid_native_apps(links: &[NativeAppLinkDto]) -> bool {
    links.len() <= MAX_PROFILE_NATIVE_APPS
        && links
            .windows(2)
            .all(|pair| pair[0].platform < pair[1].platform)
        && links.iter().all(|link| {
            valid_profile_token(&link.platform)
                && link.url.len() <= MAX_PROFILE_URL_BYTES
                && link
                    .url
                    .strip_prefix("https://")
                    .is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'))
                && !link
                    .url
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace())
        })
}
