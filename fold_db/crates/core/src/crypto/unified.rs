//! The Unified key rule and the Unified encryption wrapper, as the store and the node call them.
//!
//! The rule and the wrapper are defined once, in the contract crate `unified_crypto`
//! (`contracts/unified_crypto`): the labels, the derivation, the wrapper byte, the bound data
//! of a log seal and the seal to a key. Nothing here holds a byte of them. This module adds
//! the two things a contract crate may not do: it draws the random nonce of [`seal`] and the
//! random one-time secret of [`seal_to_key`], and it gives the errors of this crate.
//!
//! The byte vectors are `contracts/mutation_log/vectors/keys.json`; the program
//! `unified-crypto-vectors` of the contract crate checks the functions against them in CI.

use aes_gcm::aead::{AeadCore, OsRng};
use aes_gcm::Aes256Gcm;
use ed25519_dalek::SigningKey;
use unified_crypto::SealError;
use x25519_dalek::StaticSecret;

use super::{CryptoError, CryptoResult};

pub use unified_crypto::{
    database_salt, derive, log_seal_bound, read_key, unknown_wrapper, unknown_wrapper_to_key,
    DB_SALT, KEY_READ, SEAL_TO_KEY,
};

impl From<SealError> for CryptoError {
    fn from(error: SealError) -> Self {
        match error {
            SealError::Seal => Self::EncryptionFailed(error.to_string()),
            SealError::Open => Self::DecryptionFailed(error.to_string()),
            SealError::Short(_) => Self::InvalidFormat(error.to_string()),
            SealError::Wrapper(wrapper) => Self::UnsupportedVersion(wrapper),
            SealError::Recipient => Self::KeyError(error.to_string()),
        }
    }
}

/// A fresh random nonce for one sealed value.
fn nonce() -> [u8; unified_crypto::NONCE_BYTES] {
    Aes256Gcm::generate_nonce(&mut OsRng).into()
}

/// Seal `plain` under `key`, bound to `bound`, with a fresh random nonce
/// (`unified_crypto::seal`).
pub fn seal(key: &[u8; 32], bound: &[u8], plain: &[u8]) -> CryptoResult<Vec<u8>> {
    Ok(unified_crypto::seal(key, bound, plain, nonce())?)
}

/// Open what [`seal`] made with the same key and bound data.
pub fn open(key: &[u8; 32], bound: &[u8], sealed: &[u8]) -> CryptoResult<Vec<u8>> {
    Ok(unified_crypto::open(key, bound, sealed)?)
}

/// Seal `plain` to the Ed25519 public key `recipient`, bound to `bound`, with a fresh random
/// one-time secret and nonce (`unified_crypto::seal_to_key`).
pub fn seal_to_key(recipient: &[u8; 32], bound: &[u8], plain: &[u8]) -> CryptoResult<Vec<u8>> {
    let one_time = StaticSecret::random_from_rng(OsRng);
    Ok(unified_crypto::seal_to_key(
        recipient,
        bound,
        plain,
        one_time.to_bytes(),
        nonce(),
    )?)
}

/// Open what [`seal_to_key`] made for the public key of `recipient` with the same bound data.
pub fn open_to_key(recipient: &SigningKey, bound: &[u8], object: &[u8]) -> CryptoResult<Vec<u8>> {
    Ok(unified_crypto::open_to_key(recipient, bound, object)?)
}
