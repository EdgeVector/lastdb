//! Dormant generic encrypted bulletin-board cloud contract. No clock, I/O or runtime routes.
#![warn(missing_docs)]

mod common;
mod proof;

pub mod api;
pub mod auth;
pub mod error;
pub mod item;
pub mod reply;
pub mod state;

pub use app_identity_crypto::{SigningKey, VerifyingKey};
pub use common::{Actor, Id, Scope, Slot, U64};
pub use item::{CipherSuite, Header, Item, WrappedKey};
pub use proof::{Signed, StatementBody};

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use serde::Serialize;
use sha2::{Digest, Sha256};

/// Independent bulletin protocol major; never a legacy relay header.
pub const PROTOCOL: u16 = 1;
/// Exact signed revision for this dormant proposal.
pub const REVISION: u16 = 1;
/// Full encoded signed card, including recipient wrappers.
pub const MAX_CARD_BYTES: usize = 32 * 1024;
/// Maximum decoded encrypted payload, before base64 expansion.
pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024;
/// Maximum recipient key wrappers in one card.
pub const MAX_RECIPIENTS: usize = 16;
/// Maximum cards or assigned writer slots in a bounded vector.
pub const MAX_ITEMS: usize = 16;
/// Maximum complete encoded signed reply, not just its item vector.
pub const MAX_PAGE_BYTES: usize = 256 * 1024;
/// Maximum complete encoded authorization bundle before parsing.
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
/// Maximum card lifetime in milliseconds, further bounded by writer authority.
pub const MAX_TTL_MS: u64 = 120_000;
/// Maximum signed request validity relative to the service time.
pub const MAX_REQUEST_LIFETIME_MS: u64 = 30_000;
/// Maximum service-issued access lease duration.
pub const MAX_LEASE_MS: u64 = 120_000;

/// Bound untrusted HTTP bytes before parsing; authentication still requires `api::verify_bundle`.
pub fn decode_request(bytes: &[u8]) -> Result<api::AuthorizationBundle, ContractError> {
    if bytes.len() > MAX_REQUEST_BYTES {
        return Err(ContractError::Invalid("request.bytes"));
    }
    serde_json::from_slice(bytes).map_err(|_| ContractError::Encoding)
}

/// Bound untrusted HTTP bytes before parsing; authenticate with `reply::verify_reply` afterward.
pub fn decode_reply(bytes: &[u8]) -> Result<Signed<reply::Reply>, ContractError> {
    if bytes.len() > MAX_PAGE_BYTES {
        return Err(ContractError::Invalid("reply.bytes"));
    }
    serde_json::from_slice(bytes).map_err(|_| ContractError::Encoding)
}

/// Structural or cryptographic contract failure, without untrusted provider details.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ContractError {
    /// A bounded public field or invariant failed validation.
    #[error("invalid {0}")]
    Invalid(&'static str),
    /// A configured identity did not verify the canonical proof.
    #[error("signature")]
    Signature,
    /// Serialization or canonical binary decoding failed.
    #[error("encoding")]
    Encoding,
    /// An unsupported protocol major or revision was supplied.
    #[error("version")]
    Version,
}

pub(crate) fn canonical<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, ContractError> {
    let value = serde_json::to_value(value).map_err(|_| ContractError::Encoding)?;
    app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)
}

pub(crate) fn hash_bytes(bytes: &[u8]) -> Id {
    Id::from_bytes(Sha256::digest(bytes).into())
}

pub(crate) fn decode_b64(value: &str, max: usize) -> Result<Vec<u8>, ContractError> {
    if value.len() > max.saturating_mul(4).saturating_div(3).saturating_add(4) {
        return Err(ContractError::Encoding);
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| ContractError::Encoding)?;
    if bytes.len() > max || URL_SAFE_NO_PAD.encode(&bytes) != value {
        return Err(ContractError::Encoding);
    }
    Ok(bytes)
}

pub(crate) fn fixed_b64(value: &str, length: usize) -> Result<(), ContractError> {
    if decode_b64(value, length)?.len() != length {
        return Err(ContractError::Encoding);
    }
    Ok(())
}

pub(crate) fn verifying_key(id: Id) -> Result<VerifyingKey, ContractError> {
    app_identity_crypto::verifying_key_from_base64(&STANDARD.encode(id.as_bytes()))
        .map_err(|_| ContractError::Signature)
}
