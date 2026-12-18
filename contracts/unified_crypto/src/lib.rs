//! The Unified key rule and the Unified encryption wrapper: the one definition.
//!
//! ```text
//! derive(key, label, context) = HKDF-SHA256(ikm = key, salt = empty,
//!                                           info = label ‖ 0x00 ‖ context), 32 bytes
//! sealed   = 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)      AES-256-GCM, the bound data as
//!                                                         additional data
//! to a key = one_time_public(32) ‖ sealed                 key = derive(X25519 secret, "seal.to-key",
//!                                                         one_time_public ‖ recipient ‖ bound)
//! ```
//!
//! A sealed value is bound to its place. A change in a log is bound to
//! `database(32) ‖ signer(32) ‖ stream(32) ‖ seq(8)` ([`log_seal_bound`]), so a ciphertext
//! moved to another database, signer, stream or position does not open.
//!
//! A value sealed to a key goes to the recipient's Ed25519 public key in its Montgomery
//! form. The recipient opens it with the unreduced clamped scalar of its Ed25519 secret
//! key, which is the X25519 secret of that public key.
//!
//! The nonce bound of wrapper `0x01`: the nonce is 12 random bytes, so one key may seal at most
//! 2^32 values ([`MAX_SEALS_PER_KEY`], NIST SP 800-38D §8.3). Past that, the chance that two
//! values share a nonce exceeds 2^-32, and a shared nonce under AES-GCM gives away the
//! authentication key. Every key that seals many values is a derived key with a narrow scope (the
//! read key of one database, the key of one store block, the one-time key of a value sealed to a
//! key), so no key comes near the bound in use. A later wrapper byte that needs more values per
//! key changes the nonce rule, not this one.
//!
//! This crate draws no randomness. [`seal`] takes its nonce and [`seal_to_key`] its one-time
//! secret from the caller, who must give fresh random bytes each time. The byte vectors are
//! `contracts/mutation_log/vectors/keys.json`; `unified-crypto-vectors` checks these functions
//! against them.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use app_identity_crypto::{SigningKey, VerifyingKey};
use hkdf::Hkdf;
use sha2::Sha256;
use thiserror::Error;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

/// The key label of the read key of a database: `derive(node seed, "key.read", database id)`.
pub const KEY_READ: &str = "key.read";
/// The key label of the salt of a database whose id every device of its owner derives alone:
/// `derive(node seed, "db.salt", context)`.
pub const DB_SALT: &str = "db.salt";
/// The key label of the key of a value sealed to a public key.
pub const SEAL_TO_KEY: &str = "seal.to-key";

/// The wrapper byte of a sealed value this build makes and opens.
pub const WRAPPER: u8 = 0x01;
/// The bytes of the nonce of a sealed value.
pub const NONCE_BYTES: usize = 12;
/// The bytes of the tag of a sealed value.
pub const TAG_BYTES: usize = 16;
/// The most values one key may seal under wrapper `0x01`, whose nonces are random: 2^32.
pub const MAX_SEALS_PER_KEY: u64 = 1 << 32;
/// The bytes of the shortest sealed value: the wrapper byte, the nonce and the tag.
pub const SEALED_MIN_BYTES: usize = 1 + NONCE_BYTES + TAG_BYTES;

/// Why a value was not sealed or not opened.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SealError {
    /// The cipher refused to seal.
    #[error("the value was not sealed")]
    Seal,
    /// The sealed value does not open with this key and bound data.
    #[error("the sealed value does not open with this key and bound data")]
    Open,
    /// The bytes are shorter than a sealed value.
    #[error("{0} bytes are shorter than a sealed value")]
    Short(usize),
    /// The wrapper byte is not the one this build opens.
    #[error("the wrapper byte {0} is not one this LastDB opens")]
    Wrapper(u8),
    /// The recipient key is not a usable encryption key.
    #[error("the recipient key is not a usable encryption key")]
    Recipient,
}

/// The Unified key rule: `HKDF-SHA256(ikm = key, salt = empty, info = label ‖ 0x00 ‖ context)`,
/// 32 bytes.
///
/// # Panics
///
/// Never: 32 bytes is a valid HKDF-SHA256 output length.
#[must_use]
pub fn derive(key: &[u8], label: &str, context: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut info = Vec::with_capacity(label.len() + 1 + context.len());
    info.extend_from_slice(label.as_bytes());
    info.push(0);
    info.extend_from_slice(context);
    let mut out = Zeroizing::new([0u8; 32]);
    Hkdf::<Sha256>::new(None, key)
        .expand(&info, &mut out[..])
        .expect("32 bytes is a valid HKDF-SHA256 output length");
    out
}

/// The read key of a database of the owner with this node seed.
#[must_use]
pub fn read_key(node_seed: &[u8; 32], database: &[u8; 32]) -> Zeroizing<[u8; 32]> {
    derive(node_seed, KEY_READ, database)
}

/// The creation salt of a database that must get the same id on every device of the owner
/// and on every run. `context` says which database of the owner it is.
#[must_use]
pub fn database_salt(node_seed: &[u8; 32], context: &[u8]) -> [u8; 32] {
    *derive(node_seed, DB_SALT, context)
}

/// The data a log seal is bound to: `database(32) ‖ signer(32) ‖ stream(32) ‖ seq(8)`.
#[must_use]
pub fn log_seal_bound(
    database: &[u8; 32],
    signer: &[u8; 32],
    stream: &[u8; 32],
    seq: u64,
) -> Vec<u8> {
    let mut bound = Vec::with_capacity(104);
    bound.extend_from_slice(database);
    bound.extend_from_slice(signer);
    bound.extend_from_slice(stream);
    bound.extend_from_slice(&seq.to_be_bytes());
    bound
}

/// Seal `plain` under `key`, bound to `bound`: `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)`.
/// `nonce` must be fresh random bytes for every value sealed under one key.
///
/// # Errors
///
/// [`SealError::Seal`] when the cipher refuses the value.
pub fn seal(
    key: &[u8; 32],
    bound: &[u8],
    plain: &[u8],
    nonce: [u8; NONCE_BYTES],
) -> Result<Vec<u8>, SealError> {
    let sealed = Aes256Gcm::new(key.into())
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plain,
                aad: bound,
            },
        )
        .map_err(|_| SealError::Seal)?;
    let mut out = Vec::with_capacity(1 + NONCE_BYTES + sealed.len());
    out.push(WRAPPER);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Open what [`seal`] made with the same key and bound data.
///
/// # Errors
///
/// [`SealError::Short`], [`SealError::Wrapper`] for a wrapper byte of another LastDB, and
/// [`SealError::Open`] for another key, other bound data or changed bytes.
pub fn open(key: &[u8; 32], bound: &[u8], sealed: &[u8]) -> Result<Vec<u8>, SealError> {
    if sealed.len() < SEALED_MIN_BYTES {
        return Err(SealError::Short(sealed.len()));
    }
    let Some((wrapper, rest)) = sealed.split_first() else {
        return Err(SealError::Short(0));
    };
    if *wrapper != WRAPPER {
        return Err(SealError::Wrapper(*wrapper));
    }
    let (nonce, msg) = rest.split_at(NONCE_BYTES);
    Aes256Gcm::new(key.into())
        .decrypt(Nonce::from_slice(nonce), Payload { msg, aad: bound })
        .map_err(|_| SealError::Open)
}

/// The wrapper byte of `sealed` when it is not the one [`open`] opens: a newer LastDB made it.
/// `None` for the wrapper this build opens, and for no bytes at all, which is damage.
#[must_use]
pub fn unknown_wrapper(sealed: &[u8]) -> Option<u8> {
    sealed
        .first()
        .copied()
        .filter(|wrapper| *wrapper != WRAPPER)
}

/// [`unknown_wrapper`] of the sealed part of what [`seal_to_key`] made.
#[must_use]
pub fn unknown_wrapper_to_key(object: &[u8]) -> Option<u8> {
    object
        .split_first_chunk::<32>()
        .and_then(|(_, sealed)| unknown_wrapper(sealed))
}

fn to_key_key(
    shared: &[u8; 32],
    one_time_public: &[u8; 32],
    recipient: &[u8; 32],
    bound: &[u8],
) -> Zeroizing<[u8; 32]> {
    let mut context = Vec::with_capacity(64 + bound.len());
    context.extend_from_slice(one_time_public);
    context.extend_from_slice(recipient);
    context.extend_from_slice(bound);
    derive(shared, SEAL_TO_KEY, &context)
}

/// Seal `plain` to the Ed25519 public key `recipient`, bound to `bound`:
/// `one_time_public(32) ‖ sealed`. Only the holder of the recipient's secret key opens it.
/// `one_time_secret` and `nonce` must be fresh random bytes for every value.
///
/// # Errors
///
/// [`SealError::Recipient`] when `recipient` is no usable encryption key, and as [`seal`].
pub fn seal_to_key(
    recipient: &[u8; 32],
    bound: &[u8],
    plain: &[u8],
    one_time_secret: [u8; 32],
    nonce: [u8; NONCE_BYTES],
) -> Result<Vec<u8>, SealError> {
    let recipient_key = VerifyingKey::from_bytes(recipient).map_err(|_| SealError::Recipient)?;
    let recipient_public = PublicKey::from(recipient_key.to_montgomery().to_bytes());
    let one_time = StaticSecret::from(one_time_secret);
    let one_time_public = PublicKey::from(&one_time);
    let shared = one_time.diffie_hellman(&recipient_public);
    if !shared.was_contributory() {
        return Err(SealError::Recipient);
    }
    let key = to_key_key(
        shared.as_bytes(),
        one_time_public.as_bytes(),
        recipient,
        bound,
    );
    let sealed = seal(&key, bound, plain, nonce)?;
    let mut object = Vec::with_capacity(32 + sealed.len());
    object.extend_from_slice(one_time_public.as_bytes());
    object.extend_from_slice(&sealed);
    Ok(object)
}

/// Open what [`seal_to_key`] made for the public key of `recipient` with the same bound data.
///
/// # Errors
///
/// [`SealError::Short`] for bytes shorter than a one-time public key,
/// [`SealError::Recipient`] for a one-time key that gives no secret, and as [`open`].
pub fn open_to_key(
    recipient: &SigningKey,
    bound: &[u8],
    object: &[u8],
) -> Result<Vec<u8>, SealError> {
    let Some((one_time_public, sealed)) = object.split_first_chunk::<32>() else {
        return Err(SealError::Short(object.len()));
    };
    // The unreduced scalar of the Ed25519 key; X25519 clamps it. Its public point is the
    // Montgomery form of the recipient's public key.
    let secret = StaticSecret::from(recipient.to_scalar_bytes());
    let shared = secret.diffie_hellman(&PublicKey::from(*one_time_public));
    if !shared.was_contributory() {
        return Err(SealError::Recipient);
    }
    let key = to_key_key(
        shared.as_bytes(),
        one_time_public,
        &recipient.verifying_key().to_bytes(),
        bound,
    );
    open(&key, bound, sealed)
}
