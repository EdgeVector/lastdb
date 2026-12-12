//! Canonical non-relay LastDB Cloud HTTP API contracts.
//!
//! Pure data and wire DTOs (no I/O, network, clock, or randomness).
//! Environment-specific origins (including `mailbox_origin`) and pinned keys
//! live in `lastdb_node/environments.json` and runtime DEV configuration.
//! Covers:
//! - [`auth`]: CLI device registration, payments status/checkout/portal/webhook, developer API keys, and key validation.
//! - [`mailbox`]: Contract-only encrypted mailbox upload; paid accounts upload objects, and one invite voucher pays for a single 64 KiB request.
//! - [`registry`]: App registry publish/inspect/withdraw/health and signed list/rank documents.
//! - [`node_release`]: Signed node release list (`v1/node/{channel}/{target}.json`).
//! - [`route`]: Every HTTP route as a marker type in [`route::ROUTES`]; OpenAPI paths come from that table.
//!   Includes `POST /v1/usage` (body [`usage_events::UsageEvent`]) and `POST /api/developer/validate-key`.
//!
//! The `lastdb-cloud-openapi` binary (feature `schema`) emits
//! `contracts/snapshots/lastdb-cloud.openapi.json`.

pub mod auth;
pub mod decode;
pub mod mailbox;
pub mod node_release;
#[cfg(feature = "schema")]
pub mod openapi;
pub mod registry;
mod registry_rank;
mod registry_revocation;
mod registry_rotation;
mod registry_statements;
pub mod registry_tarball;
pub mod route;
