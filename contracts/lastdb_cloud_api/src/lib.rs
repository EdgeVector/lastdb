//! Canonical non-relay LastDB Cloud HTTP API contracts.
//!
//! Pure data and wire DTOs (no I/O, network, clock, or randomness).
//! Environment-specific origins (including `mailbox_origin`) and pinned keys
//! live in `lastdb_node/environments.json` and runtime DEV configuration.
//! Covers:
//! - [`error`]: the one refusal type, [`error::CloudApiError`], with the open [`error::CloudErrorCode`].
//! - [`auth`]: signed device registration, payments status/checkout/portal, developer API keys, earnings, bill credits, and Stripe Connect cash payouts.
//! - [`mailbox`]: Encrypted mailbox upload; paid accounts upload objects, and one invite voucher pays for a single 64 KiB request.
//! - [`registry`]: App registry publish/inspect/withdraw/health and signed list (`/lists/v3`), rank (`/rank/v2`) and recommendation (`/recommend/v1`) documents.
//! - [`registry_profile`] and [`registry_store`]: the publisher-signed app profile and the signed store document (`/store/v1`).
//! - [`registry_count`]: the install count a node sends for a listed app.
//! - [`registry_rating`]: the star rating an account gives a listed app.
//! - [`node_release`]: Signed node release list (`/node/v2/{channel}/{target}.json`).
//! - [`route`]: Every HTTP route as a marker type in [`route::ROUTES`]; OpenAPI paths come from that table.
//!   Includes `POST /v5/usage` (body [`usage_events::UsageEvent`]).
//!
//! Requests are read strictly; replies, refusals and signed documents tolerantly (a member a
//! reader does not know is ignored, an enum value it does not know is `unknown`).
//!
//! The `lastdb-cloud-openapi` binary (feature `schema`) emits
//! `contracts/snapshots/lastdb-cloud.openapi.json`.

// Use one literal for the version and for the Cloud and registry HTTP operations.
// Mailbox operations have a separate namespace but the same contract version.
macro_rules! cloud_api_version {
    () => {
        5
    };
}

macro_rules! cloud_path {
    ($rest:literal) => {
        concat!("/v", cloud_api_version!(), $rest)
    };
}

macro_rules! mailbox_path {
    ($rest:literal) => {
        concat!("/mailbox/v", cloud_api_version!(), $rest)
    };
}

/// The non-relay LastDB Cloud API version.
///
/// A node or CLI and LastDB Cloud are released apart. Within one version every route and
/// type that exists stays as it is; a new route or type is an addition. A change to
/// anything that exists, or a removal, raises this number
/// (`scripts/ci/check_contracts.py`).
pub const CLOUD_API_VERSION: u32 = cloud_api_version!();

pub mod auth;
pub mod decode;
pub mod error;
pub mod mailbox;
pub mod node_release;
#[cfg(feature = "schema")]
pub mod openapi;
pub mod registry;
pub mod registry_count;
mod registry_health;
pub mod registry_profile;
mod registry_rank;
pub mod registry_rating;
mod registry_recommend;
mod registry_revocation;
mod registry_rotation;
mod registry_statements;
pub mod registry_store;
pub mod registry_tarball;
mod registry_verified;
pub mod route;
pub mod scalar;
