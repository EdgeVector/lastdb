//! Canonical LastDB Disk Format contract.
//!
//! Pure data and pure validation (no I/O, clock, randomness, or runtime dependencies).
//! Consolidates on-disk format versions, binary file descriptors (`vendor/laststore`),
//! HKDF/HMAC/AAD crypto domains, home layout, the single snapshot file whitelist,
//! physical collections, KV key prefixes, key escaping rules, and the type of every stored
//! row and file.
//!
//! The manifest is derived, not listed: each constants module declares its constants in one
//! `manifest_consts!` block, and [`stored`](self) names every stored row and file with its type.
//!
//! The `disk-format-manifest` binary (feature `schema`) emits
//! `contracts/snapshots/disk-format.manifest.json`.

mod absent;
#[macro_use]
mod consts;
#[macro_use]
mod stored_enum;

pub mod accepted_member;
pub mod binary;
pub mod crypto;
pub mod dto_home;
pub mod dto_ops;
pub mod dto_schema;
pub mod dto_share;
pub mod dto_store;
mod dto_store_accepted;
pub mod dto_store_replay;
mod dto_store_spool;
pub mod dto_sync;
pub mod dto_upgrade;
pub mod kv;
pub mod layout;
#[cfg(feature = "schema")]
pub mod manifest;
pub mod snapshot;
#[cfg(feature = "schema")]
mod stored;
pub mod versions;

pub(crate) use absent::present as some;
