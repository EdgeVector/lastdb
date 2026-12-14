//! The Unified key rule and the Unified encryption wrapper of the unified protocol.
//!
//! ```text
//! derive(key, label, context) = HKDF-SHA256(ikm = key, salt = empty, info = label ‖ 0x00 ‖ context) → 32 bytes
//!
//! sealed   = 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)      AES-256-GCM, bound data named by the user
//! to a key = one_time_public(32) ‖ sealed                 key = derive(X25519 secret, "seal.to-key",
//!                                                               one_time_public ‖ recipient ‖ bound)
//! ```
//!
//! [`derive`] is the one key derivation. [`seal`] and [`open`] are the one wrapper: they are
//! [`super::envelope`], whose first byte `0x01` is the wrapper byte. [`seal_to_key`] and
//! [`open_to_key`] seal to a person: the recipient is an Ed25519 public key, used for X25519
//! in its Montgomery form, as a proposal sealed to the owner is today.
//!
//! A log seal is bound to `database ‖ signer ‖ stream ‖ seq` ([`log_seal_bound`]), as today.
//!
//! The node still derives its read keys, creation salts and proposal keys with the labels of
//! `disk_format::crypto`. Step 3 of the unified protocol moves it to these functions together
//! with the new home format, because a home holds data sealed under the keys of today. The
//! byte vectors are `contracts/mutation_log/vectors/keys.json`; the example program
//! `unified_crypto_vectors` of this crate checks these functions against them in CI.

use aes_gcm::aead::OsRng;
use ed25519_dalek::{SigningKey, VerifyingKey};
use hkdf::Hkdf;
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use super::envelope::{decrypt_envelope_with_aad, encrypt_envelope_with_aad};
use super::{CryptoError, CryptoResult};

/// The key label of the read key of a database: `derive(node seed, "key.read", database id)`.
pub const KEY_READ: &str = "key.read";
/// The key label of the creation salt of a database that must get the same id again:
/// `derive(node seed, "db.salt", context)`.
pub const DB_SALT: &str = "db.salt";
/// The key label of a seal to a key.
pub const SEAL_TO_KEY: &str = "seal.to-key";

/// The Unified key rule: `HKDF-SHA256(ikm = key, salt = empty, info = label ‖ 0x00 ‖ context)`,
/// 32 bytes.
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
pub fn read_key(node_seed: &[u8; 32], database: &[u8; 32]) -> Zeroizing<[u8; 32]> {
    derive(node_seed, KEY_READ, database)
}

/// The creation salt of a database that must get the same id on every device of the owner
/// and on every run. `context` says which database of the owner it is.
pub fn database_salt(node_seed: &[u8; 32], context: &[u8]) -> [u8; 32] {
    *derive(node_seed, DB_SALT, context)
}

/// The data a log seal is bound to: `database(32) ‖ signer(32) ‖ stream(32) ‖ seq(8)`.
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

/// Seal `plain` under `key`, bound to `bound`: `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)` with
/// a fresh random nonce.
pub fn seal(key: &[u8; 32], bound: &[u8], plain: &[u8]) -> CryptoResult<Vec<u8>> {
    encrypt_envelope_with_aad(key, bound, plain)
}

/// Open what [`seal`] made with the same key and bound data.
pub fn open(key: &[u8; 32], bound: &[u8], sealed: &[u8]) -> CryptoResult<Vec<u8>> {
    decrypt_envelope_with_aad(key, bound, sealed)
}

/// The wrapper byte of `sealed` when it is not the one [`open`] opens: a newer LastDB made it.
/// `None` for the wrapper this build opens, and for no bytes at all, which is damage.
#[must_use]
pub fn unknown_wrapper(sealed: &[u8]) -> Option<u8> {
    sealed
        .first()
        .copied()
        .filter(|wrapper| *wrapper != super::envelope::ENVELOPE_VERSION)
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

fn unusable() -> CryptoError {
    CryptoError::KeyError("the recipient key is not a usable encryption key".into())
}

/// Seal `plain` to the Ed25519 public key `recipient`, bound to `bound`:
/// `one_time_public(32) ‖ sealed`. Only the holder of the recipient's secret key opens it.
pub fn seal_to_key(recipient: &[u8; 32], bound: &[u8], plain: &[u8]) -> CryptoResult<Vec<u8>> {
    let recipient_key = VerifyingKey::from_bytes(recipient).map_err(|_| unusable())?;
    let recipient_public = PublicKey::from(recipient_key.to_montgomery().to_bytes());
    let one_time = StaticSecret::random_from_rng(OsRng);
    let one_time_public = PublicKey::from(&one_time);
    let shared = one_time.diffie_hellman(&recipient_public);
    if !shared.was_contributory() {
        return Err(unusable());
    }
    let key = to_key_key(
        shared.as_bytes(),
        one_time_public.as_bytes(),
        recipient,
        bound,
    );
    let sealed = seal(&key, bound, plain)?;
    let mut object = Vec::with_capacity(32 + sealed.len());
    object.extend_from_slice(one_time_public.as_bytes());
    object.extend_from_slice(&sealed);
    Ok(object)
}

/// Open what [`seal_to_key`] made for the public key of `recipient` with the same bound data.
pub fn open_to_key(recipient: &SigningKey, bound: &[u8], object: &[u8]) -> CryptoResult<Vec<u8>> {
    let Some((one_time_public, sealed)) = object.split_first_chunk::<32>() else {
        return Err(CryptoError::InvalidFormat(
            "a seal to a key is shorter than its one-time public key".into(),
        ));
    };
    // The unreduced scalar of the Ed25519 key; X25519 clamps it. Its public point is the
    // Montgomery form of the recipient's public key.
    let secret = StaticSecret::from(recipient.to_scalar_bytes());
    let shared = secret.diffie_hellman(&PublicKey::from(*one_time_public));
    if !shared.was_contributory() {
        return Err(unusable());
    }
    let key = to_key_key(
        shared.as_bytes(),
        one_time_public,
        &recipient.verifying_key().to_bytes(),
        bound,
    );
    open(&key, bound, sealed)
}
