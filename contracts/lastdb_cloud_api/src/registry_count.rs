//! Install counts: a node says that it installed a listed app (`POST /v5/apps/{app_id}/count`).
//!
//! The registry keeps totals and publishes them in the signed store document. It never
//! publishes which account installed which app.
//!
//! There are two kinds of count, told apart by the credential alone:
//! - **Verified.** The request carries a developer API key. LastDB Cloud issues one only to an
//!   account that pays or holds an App Registry alpha grant. The registry counts the app once
//!   for that account, however many machines or installs the account has.
//! - **Anonymous.** The request carries no credential and nothing that names the node. Anyone
//!   can send it, so the store weighs it far below a verified count.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Count one event for a listed public app (`POST`).
pub const REGISTRY_APP_COUNT_PATH_TEMPLATE: &str = cloud_path!("/apps/{app_id}/count");
/// The `kind` of a first install of the app on a node.
pub const COUNT_KIND_INSTALL: &str = "install";
/// `status` of a counted event. A repeated verified count of one account answers the same.
pub const COUNT_STATUS_COUNTED: &str = "counted";

/// Request body for `POST /v5/apps/{app_id}/count`. It names the event and nothing else: no
/// node key, no install id and no version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppCountRequest {
    /// What happened: [`COUNT_KIND_INSTALL`].
    #[cfg_attr(feature = "schema", schemars(extend("const" = COUNT_KIND_INSTALL)))]
    pub kind: String,
}

/// 2xx response body for `POST /v5/apps/{app_id}/count`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppCountResponse {
    /// [`COUNT_STATUS_COUNTED`]. It does not say whether the count was new for the account.
    pub status: String,
}
