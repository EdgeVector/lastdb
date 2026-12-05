//! Versioned R2-first log publication and gossip contract. Pure types and functions only.
//!
//! No program serves this protocol yet. Its namespace is independent of relay protocol 1.
//! Original mutation signatures, entry hashes, admission and record semantics remain canonical
//! in `mutation_log`. ExeMem consumes this crate through its existing LastDB submodule.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

pub mod admission;
pub mod api;
pub mod auth;
mod common;
pub mod discovery;
mod file;
pub mod frame;
pub mod inventory;
pub mod migration;
pub mod peer;
mod proof;
pub mod recovery;
pub mod storage;

pub use common::*;
pub use file::*;
pub use mutation_log::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey, SignedEntry};
pub use proof::{Signed, StatementBody};

/// Independently negotiated protocol major; never sent as a legacy relay version.
pub const PROTOCOL: u16 = 1;
/// Initial contract revision. Signed documents require this exact revision.
pub const REVISION: u16 = 1;
/// Authenticated peer transport protocol identifier.
pub const PEER_PROTOCOL: &str = "/lastdb/r2-gossip/1.1";
/// Hard accepted size of a closed log file, independent of batching policy.
pub const MAX_LOG_BYTES: u64 = 8 * 1024 * 1024;
/// Maximum encoded control document or frame size.
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
/// Maximum positions or inventory entries in one page.
pub const MAX_PAGE_ITEMS: usize = 256;
/// Maximum entry/grant/hash commitments in one bounded control statement.
pub const MAX_SEEN_HASHES: usize = 1024;
/// Maximum supplied positive grant proofs in one authorization exchange.
pub const MAX_GRANT_PROOFS: usize = 16;

/// A contract refusal; runtime handlers map it to the versioned error vocabulary.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContractError {
    /// A field or invariant is malformed; contains a stable public field name only.
    #[error("invalid contract field: {0}")]
    Invalid(&'static str),
    /// The configured key, issuer binding or strict signature does not verify.
    #[error("untrusted or invalid signature")]
    Signature,
    /// Canonical encoding failed.
    #[error("cannot encode contract value")]
    Encoding,
    /// An unsupported major or revision must never silently fall back.
    #[error("unsupported R2 gossip protocol version")]
    Version,
}
