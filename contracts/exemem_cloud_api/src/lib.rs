//! Canonical non-relay Exemem Cloud HTTP API contracts.
//!
//! Pure data and wire DTOs (no I/O, network, clock, randomness, or concrete hostnames).
//! Covers:
//! - [`auth`]: CLI device registration, payments status/checkout/portal, and developer API keys.
//! - [`registry`]: App registry publish/inspect/withdraw/health and signed list/rank documents.
//! - [`node_release`]: Signed node release list (`v1/node/{channel}/{target}.json`).
//!
//! The `exemem-cloud-openapi` binary (feature `schema`) emits
//! `contracts/snapshots/exemem-cloud.openapi.json`.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

pub mod auth;
pub mod node_release;
#[cfg(feature = "schema")]
pub mod openapi;
#[cfg(feature = "schema")]
mod openapi_paths;
pub mod registry;
