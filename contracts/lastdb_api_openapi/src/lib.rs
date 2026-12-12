//! Unpublished OpenAPI generator for the LastDB socket snapshots.
//!
//! The wire types stay in `lastdb_api`. This crate turns those types and `ROUTES` into
//! `contracts/snapshots/lastdb-app-api.openapi.json` and
//! `contracts/snapshots/lastdb-owner-api.openapi.json`. It is not a crates.io dependency of
//! `lastdb_api` or `lastdb_app_client`.

#[cfg(feature = "schema")]
pub mod openapi;
