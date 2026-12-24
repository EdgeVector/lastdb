//! Star ratings: an account rates a listed app (`POST /v5/apps/{app_id}/ratings`).
//!
//! The request carries a developer API key, as a verified install count does. LastDB Cloud
//! issues one only to an account that pays or holds an App Registry alpha grant, so an app has
//! at most one rating for each such account. A later rating of the same account replaces the
//! earlier one. The account that owns the app cannot rate it.
//!
//! The registry keeps one rating for each account and app, and publishes only the number of
//! ratings at each star value, in the signed store document. It never publishes which account
//! gave which rating.
//!
//! The command line refuses to rate an app that the node has not installed. The registry
//! cannot check that, so the store must not call a rating a rating "by a user of the app".

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Rate a listed public app (`POST`).
pub const REGISTRY_APP_RATINGS_PATH_TEMPLATE: &str = cloud_path!("/apps/{app_id}/ratings");
/// `kind` of an [`AppRatingStatement`].
pub const KIND_APP_RATING: &str = "app.rating";
/// The lowest rating.
pub const MIN_STARS: u8 = 1;
/// The highest rating, and the number of star values.
pub const MAX_STARS: u8 = 5;
/// `status` of a stored rating. A first rating and a replaced one answer the same.
pub const RATING_STATUS_STORED: &str = "stored";

/// Request body for `POST /v5/apps/{app_id}/ratings`: what one account says about one app.
/// It is not signed; the developer API key of the request names the account.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppRatingStatement {
    /// [`KIND_APP_RATING`].
    #[cfg_attr(feature = "schema", schemars(extend("const" = KIND_APP_RATING)))]
    pub kind: String,
    /// The rated app. It must equal the `app_id` of the path.
    pub app_id: String,
    /// From [`MIN_STARS`] to [`MAX_STARS`].
    #[cfg_attr(feature = "schema", schemars(range(min = 1, max = 5)))]
    pub stars: u8,
    /// The version of the app that the rating account has installed.
    #[cfg_attr(feature = "schema", schemars(length(min = 1, max = 128)))]
    pub app_version: String,
    /// When the account gave the rating, as an RFC 3339 time.
    #[cfg_attr(feature = "schema", schemars(length(min = 1, max = 64)))]
    pub rated_at: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/ratings`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppRatingResponse {
    /// [`RATING_STATUS_STORED`]. It does not say whether the rating replaced an earlier one.
    pub status: String,
}
