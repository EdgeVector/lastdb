//! Canonical LastDB Disk Format contract.
//!
//! Pure data and pure validation (no I/O, clock, randomness, or runtime dependencies).
//! Consolidates on-disk format versions, binary file descriptors (`vendor/laststore`),
//! HKDF/HMAC/AAD crypto domains, home layout, the single snapshot file whitelist,
//! physical collections, KV key prefixes, and key escaping rules.
//!
//! The `disk-format-manifest` binary (feature `schema`) emits
//! `contracts/snapshots/disk-format.manifest.json`.

pub mod binary;
pub mod crypto;
pub mod kv;
pub mod layout;
#[cfg(feature = "schema")]
pub mod manifest;
pub mod versions;
