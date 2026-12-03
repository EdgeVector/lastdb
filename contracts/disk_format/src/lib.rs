//! Canonical LastDB Disk Format contract.
//!
//! Pure data and pure validation (no I/O, clock, randomness, or runtime dependencies).
//! Consolidates on-disk format versions, binary file descriptors (`vendor/laststore`),
//! HKDF/HMAC/AAD crypto domains, home layout, the single snapshot file whitelist,
//! physical collections, KV key prefixes, and key escaping rules.
//!
//! The `disk-format-manifest` binary (feature `schema`) emits
//! `contracts/snapshots/disk-format.manifest.json`.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

pub mod binary;
pub mod crypto;
pub mod dto_home;
pub mod dto_ops;
pub mod dto_store;
pub mod dto_store_replay;
mod dto_store_spool;
pub mod dto_sync;
pub mod kv;
pub mod layout;
#[cfg(feature = "schema")]
pub mod manifest;
#[cfg(feature = "schema")]
mod manifest_schemas;
#[cfg(feature = "schema")]
mod manifest_sections;
pub mod versions;
