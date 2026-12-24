//! `lastdb app` CLI `--json` outputs of the registry commands: `publish`, `withdraw`,
//! `revoke`, `rotate-key`, `search` and `recommend`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `lastdb app publish`: the registry reply and where the listing lives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppPublishJson {
    pub status: String,
    /// `public` or `private`; present once the release is listed.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub audience: Option<String>,
    /// The list URL, or the saved private list locator.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub index: Option<String>,
    /// The private list path, when the registry environment is not a known one.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub private_list_path: Option<String>,
}

/// `lastdb app withdraw --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppWithdrawJson {
    pub api_version: u32,
    /// The app contract version. Older output has only `api_version`.
    #[serde(
        default,
        deserialize_with = "crate::some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub app_api_version: Option<u32>,
    pub app_id: String,
    /// Present only when one version was withdrawn.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub app_version: Option<String>,
    pub channel: String,
    pub environment: String,
    pub status: String,
}

/// `lastdb app rate --json`: the rating the registry stored for this node's account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRateJson {
    pub app_id: String,
    /// The installed version that was rated.
    pub app_version: String,
    pub environment: String,
    /// From 1 to 5.
    pub stars: u8,
    pub status: String,
}

/// `lastdb app revoke --json`: the first signed statement and every channel it was sent to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRevokeJson {
    pub api_version: u32,
    /// The app contract version. Older output has only `api_version`.
    #[serde(
        default,
        deserialize_with = "crate::some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub app_api_version: Option<u32>,
    pub app_id: String,
    pub channel: String,
    pub channels: Vec<String>,
    pub environment: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub reason: Option<String>,
    pub revoked_at: String,
    pub signer_key: String,
    pub status: String,
    pub target: AppRevokeTargetJson,
}

/// What [`AppRevokeJson`] revoked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRevokeTargetJson {
    /// `version`, `sha`, `delegate_key` or `publisher_key`.
    #[serde(rename = "type")]
    pub target_type: String,
    pub value: String,
}

/// `lastdb app rotate-key --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRotateKeyJson {
    pub app_id: String,
    pub environment: String,
    pub key_id: String,
    pub new_publisher_key: String,
    pub old_publisher_key: String,
    /// Null when the registry did not report the time.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub rotated_at: Option<String>,
}

/// `lastdb app search --json`: the listed public apps, highest score first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSearchJson {
    pub channel: String,
    pub environment: String,
    /// Null when the command browses every app.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub query: Option<String>,
    pub apps: Vec<AppSearchRowJson>,
}

/// One app of [`AppSearchJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppSearchRowJson {
    pub app_id: String,
    pub version: String,
    /// The signed rank score; 0 when the app is unranked.
    pub score: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub description: Option<String>,
    pub publisher_account: String,
    pub schemas_read: Vec<String>,
    pub schemas_write: Vec<String>,
    /// App ids mapped to npm-compatible version ranges.
    pub dependencies: BTreeMap<String, String>,
    /// From the signed store document. Absent when the app has no profile there.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub display_name: Option<String>,
    /// The store category id. Absent when the app is uncategorized.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub category: Option<String>,
    /// The store tags. Absent when the app has none.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub tags: Option<Vec<String>>,
    /// Accounts that installed the app, from the signed store document: one for each paying
    /// account. Absent, as are the three counts below, until the registry publishes them.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub installs_verified: Option<u64>,
    /// The part of `installs_verified` counted in the last 7 days.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub installs_verified_7d: Option<u64>,
    /// Installs reported with no account. Anyone can send one, so it is not a number of people.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub installs_anonymous: Option<u64>,
    /// The part of `installs_anonymous` counted in the last 7 days.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub installs_anonymous_7d: Option<u64>,
    /// The registry's store order: a higher number comes first. Absent until the registry
    /// publishes it for the app.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub popularity: Option<u64>,
    /// The number of ratings at each star value, from 1 star to 5 stars. Absent until the
    /// registry publishes the ratings of the app.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<u64>"))]
    pub stars: Option<Vec<u64>>,
}

/// `lastdb app recommend --json`: listed public apps that go with the installed apps, highest
/// score first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRecommendJson {
    pub channel: String,
    pub environment: String,
    /// The ids of the apps installed on this machine, which the recommendations start from.
    pub installed: Vec<String>,
    pub apps: Vec<AppRecommendRowJson>,
}

/// One app of [`AppRecommendJson`]. It is listed on the channel and not installed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRecommendRowJson {
    pub app_id: String,
    pub version: String,
    /// The sum of the scores of `reasons`.
    pub score: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub description: Option<String>,
    /// Why the registry relates this app to installed apps, strongest first. Never empty.
    pub reasons: Vec<AppRecommendReasonJson>,
}

/// One reason of [`AppRecommendRowJson`], from the signed recommendation document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppRecommendReasonJson {
    /// The installed app the registry relates the recommended app to.
    pub installed_app: String,
    pub score: u64,
    /// One short sentence written by the registry.
    pub reason: String,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<AppPublishJson>();
    let _ = generator.subschema_for::<AppWithdrawJson>();
    let _ = generator.subschema_for::<AppRateJson>();
    let _ = generator.subschema_for::<AppRevokeJson>();
    let _ = generator.subschema_for::<AppRotateKeyJson>();
    let _ = generator.subschema_for::<AppSearchJson>();
    let _ = generator.subschema_for::<AppRecommendJson>();
}
