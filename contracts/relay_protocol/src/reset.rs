//! `database.reset`: wire request and answer types for erasing a personal database on a relay
//! (`docs/designs/relay-protocol.md`, "`database.reset`"). No I/O.

use serde::{Deserialize, Serialize};

use crate::StreamPosition;

/// `database.reset`: erase the database while every stream the relay holds of it is exactly as
/// named. Only the owner of a personal database may.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseResetRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// The head of every stream of the database, as `log.streams` listed them (the creation and the
    /// snapshot stream included). All are the owner's: no `signer`. At most 1024.
    pub heads: Vec<StreamPosition>,
}

/// The answer to a `database.reset`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DatabaseResetAnswer {
    /// The relay holds nothing of the database any more. Until then the caller sends the same
    /// request again.
    pub done: bool,
    /// Entries this call erased, those of erased segments included.
    pub entries_deleted: u64,
    /// Blobs this call erased.
    pub blobs_deleted: u64,
    /// The stored bytes this call released from the owner's account.
    pub released_bytes: u64,
}
