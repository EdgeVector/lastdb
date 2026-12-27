//! Direct R2 object protection using the existing Unified crypto primitives.

use app_identity_crypto::{hex_lower, sign_labeled, verify_labeled, SigningKey, VerifyingKey};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::ObjectKey;

const LOCATOR_LABEL: &str = "r2.sync.v1.locator";
const SEAL_LABEL: &str = "r2.sync.v1.seal";
const METADATA_LABEL: &str = "r2.sync.v1.metadata";
const FILE_LOCATOR_LABEL: &str = "r2.sync.v1.file-locator";

/// Opaque owner prefix derived locally. Sharing a locator does not share the owner key.
#[must_use]
pub fn owner_locator(node_seed: &[u8; 32]) -> String {
    hex_lower(&unified_crypto::derive(node_seed, LOCATOR_LABEL, b"owner")[..])
}

/// Derive a non-publicly-predictable file locator from a verified plaintext SHA-256.
#[must_use]
pub fn snapshot_file_id(read_key: &[u8; 32], plaintext_sha256: &[u8; 32]) -> String {
    hex_lower(&unified_crypto::derive(read_key, FILE_LOCATOR_LABEL, plaintext_sha256)[..])
}

/// Seal existing bytes with the Unified wrapper, bound to the exact object path.
/// Supply the domain's secret (node seed for inventory; database read key for database objects)
/// and a fresh random nonce. Do not derive the secret from the URL or a public identifier.
///
/// # Errors
/// Returns the Unified sealing error.
pub fn seal_object(
    object: &ObjectKey,
    secret: &[u8; 32],
    bytes: &[u8],
    nonce: [u8; unified_crypto::NONCE_BYTES],
) -> Result<Vec<u8>, unified_crypto::SealError> {
    let key = unified_crypto::derive(secret, SEAL_LABEL, object.bound());
    unified_crypto::seal(&key, object.bound(), bytes, nonce)
}

/// Open a sealed object at the exact path used for sealing.
///
/// # Errors
/// Refuses invalid ciphertext or a mismatched path/secret.
pub fn open_object(
    object: &ObjectKey,
    secret: &[u8; 32],
    bytes: &[u8],
) -> Result<Vec<u8>, unified_crypto::SealError> {
    let key = unified_crypto::derive(secret, SEAL_LABEL, object.bound());
    unified_crypto::open(&key, object.bound(), bytes)
}

#[derive(Serialize, Deserialize)]
struct SignedMetadata {
    payload: String,
    signature: String,
}

/// Encode owner metadata for sealing. Sign exact payload bytes, not a later JSON reconstruction.
///
/// # Errors
/// Returns a serialization error.
pub fn sign_metadata<T: Serialize>(
    object: &ObjectKey,
    owner: &SigningKey,
    value: &T,
) -> Result<Vec<u8>, serde_json::Error> {
    let payload = serde_json::to_vec(value)?;
    let signature = sign_labeled(owner, METADATA_LABEL, &object.signature_input(&payload));
    serde_json::to_vec(&SignedMetadata {
        payload: URL_SAFE_NO_PAD.encode(payload),
        signature,
    })
}

/// Verify opened metadata before decoding the exact signed bytes. The caller supplies the trusted
/// owner, validates the decoded shape, and checks its creation, generation and revision.
///
/// # Errors
/// Refuses malformed metadata or an invalid owner signature.
pub fn verify_metadata<T: DeserializeOwned>(
    object: &ObjectKey,
    owner: &VerifyingKey,
    opened: &[u8],
) -> Result<T, String> {
    let envelope: SignedMetadata =
        serde_json::from_slice(opened).map_err(|error| error.to_string())?;
    let payload = URL_SAFE_NO_PAD
        .decode(envelope.payload)
        .map_err(|error| error.to_string())?;
    verify_labeled(
        owner,
        &envelope.signature,
        METADATA_LABEL,
        &object.signature_input(&payload),
    )?;
    serde_json::from_slice(&payload).map_err(|error| error.to_string())
}

/// Verify opened metadata after learning the verifying key from the decoded payload.
///
/// Used for writer registrations that are signed by the registered device, not only the owner.
///
/// # Errors
/// Refuses malformed metadata, an undeclared signer, or an invalid signature.
pub fn verify_metadata_declared<T, F>(
    object: &ObjectKey,
    opened: &[u8],
    key_of: F,
) -> Result<T, String>
where
    T: DeserializeOwned,
    F: FnOnce(&T) -> Result<VerifyingKey, String>,
{
    let envelope: SignedMetadata =
        serde_json::from_slice(opened).map_err(|error| error.to_string())?;
    let payload = URL_SAFE_NO_PAD
        .decode(envelope.payload)
        .map_err(|error| error.to_string())?;
    let value: T = serde_json::from_slice(&payload).map_err(|error| error.to_string())?;
    let key = key_of(&value)?;
    verify_labeled(
        &key,
        &envelope.signature,
        METADATA_LABEL,
        &object.signature_input(&payload),
    )?;
    Ok(value)
}
