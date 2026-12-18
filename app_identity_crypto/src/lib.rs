//! Shared Ed25519 signatures, key identifiers and hashes.
//! Enable `jcs` for canonical JSON or `registry` for signed registry lists.
#![warn(missing_docs)]

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use ed25519_dalek::{Signature, Signer};
#[cfg(feature = "jcs")]
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[cfg(feature = "registry")]
mod access;
#[cfg(feature = "registry")]
mod delegation;
#[cfg(feature = "registry")]
mod dependencies;
#[cfg(feature = "registry")]
mod envelope;
#[cfg(feature = "registry")]
mod list;
#[cfg(feature = "registry")]
mod list_compat;
#[cfg(feature = "registry")]
mod list_entry;
#[cfg(feature = "registry")]
mod revocation;
#[cfg(feature = "registry")]
mod rotation;
#[cfg(feature = "registry")]
mod tarball;

#[cfg(feature = "registry")]
pub use access::{
    access_well_formed, registration_value, unknown_extensions, Access, SchemaSet, ALL_SCHEMAS,
    KNOWN_EXTENSIONS,
};
#[cfg(feature = "registry")]
pub use delegation::{
    delegation_statement, sign_delegation, verify_delegation, PublisherDelegation,
    PUBLISHER_DELEGATION_KIND,
};
#[cfg(feature = "registry")]
pub use dependencies::{
    compare_versions, npm_satisfies, valid_app_version, Dependencies, DependencyDeclaration,
    DependencyRequirements,
};
pub use ed25519_dalek::{SigningKey, VerifyingKey};
#[cfg(feature = "registry")]
pub use envelope::{
    decode_signed_bundle, decode_signed_bundle_with_limit, verify_detached_index_signature,
    verify_index_envelope, verify_signed_bytes, IndexSignatureEnvelope,
    IndexSignatureEnvelope as IndexSignature, SignedIndexEnvelope, MAX_SIGNATURE_ENVELOPE_BYTES,
    MAX_SIGNED_INDEX_BYTES,
};
#[cfg(feature = "registry")]
pub use list::{
    github_repo, load_interface_list, load_interface_list_bundle,
    load_interface_list_bundle_with_bytes, load_interface_list_detailed, release_statement,
    sign_release, valid_app_id, valid_dependencies, valid_source, validate_channel, InterfaceList,
    ListEntry, LoadedInterfaceList, MAX_DEPENDENCIES,
};
#[cfg(feature = "registry")]
pub use revocation::{
    is_entry_revoked, matching_revocation, revocation_matches_entry, revocation_statement,
    sign_revocation, validate_revocation_target, verify_list_revocation, verify_revocation,
    AppRevocationStatement, AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation,
    APP_REVOCATION_KIND, MAX_REVOCATION_REASON_LEN,
};
#[cfg(feature = "registry")]
pub use rotation::{
    has_unrevoked_rotation_path, key_rotation_statement, sign_key_rotation, verify_key_rotation,
    AppKeyRotationStatement, KeyRotationRecord, SignedAppKeyRotation, APP_KEY_ROTATION_KIND,
    MAX_KEY_ROTATION_HOPS,
};
#[cfg(feature = "registry")]
pub use tarball::{
    sign_tarball, tarball_key, tarball_statement, valid_sha256_hex, verify_tarball_meta,
    RegistryTarballMeta, APP_TARBALL_KIND, MAX_APP_TARBALL_BYTES,
};

const PUBLIC_KEY_LEN: usize = ed25519_dalek::PUBLIC_KEY_LENGTH;
pub(crate) const SIGNATURE_LEN: usize = ed25519_dalek::SIGNATURE_LENGTH;

/// The channels a registry list can name.
#[cfg(feature = "registry")]
pub const LIST_CHANNELS: [&str; 2] = ["stable", "next"];

/// The largest list (or list signature) a reader accepts, in bytes.
#[cfg(feature = "registry")]
pub const MAX_LIST_BYTES: usize = lastdb_cloud_api::registry::MAX_INDEX_OBJECT_BYTES;

/// Failure parsing a base64-encoded Ed25519 public key into a [`VerifyingKey`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum KeyParseError {
    #[error("public key is not valid base64")]
    /// The public key text is not standard base64.
    NotBase64,
    #[error("public key is not 32 bytes")]
    /// The decoded public key is not 32 bytes.
    WrongLength,
    #[error("public key bytes are not a valid Ed25519 point")]
    /// The 32 bytes are not a canonical Ed25519 point.
    InvalidPoint,
    #[error("public key is a small-order (weak) Ed25519 point and cannot verify any signature")]
    /// The point is a small-order Ed25519 key and cannot verify a signature.
    WeakKey,
}

/// Encode `bytes` as lowercase hex (two characters per byte).
#[must_use]
pub fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

/// Canonicalize a JSON value per RFC 8785 (JCS).
#[cfg(feature = "jcs")]
pub fn canonicalize(value: &Value) -> Result<Vec<u8>, serde_json::Error> {
    json_canon::to_vec(value)
}

/// Parse a base64 (standard alphabet, padded) Ed25519 public key into a
/// [`VerifyingKey`], rejecting non-canonical y-coordinates and small-order points.
pub fn verifying_key_from_base64(b64: &str) -> Result<VerifyingKey, KeyParseError> {
    let bytes = BASE64
        .decode(b64.as_bytes())
        .map_err(|_| KeyParseError::NotBase64)?;
    let arr: [u8; PUBLIC_KEY_LEN] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| KeyParseError::WrongLength)?;
    if !is_canonical_y(&arr) {
        return Err(KeyParseError::InvalidPoint);
    }
    let vk = VerifyingKey::from_bytes(&arr).map_err(|_| KeyParseError::InvalidPoint)?;
    if vk.is_weak() {
        return Err(KeyParseError::WeakKey);
    }
    Ok(vk)
}

fn is_canonical_y(bytes: &[u8; PUBLIC_KEY_LEN]) -> bool {
    for i in (0..PUBLIC_KEY_LEN).rev() {
        let y_byte = if i == 31 { bytes[i] & 0x7F } else { bytes[i] };
        let p_byte = match i {
            0 => 0xED,
            31 => 0x7F,
            _ => 0xFF,
        };
        if y_byte != p_byte {
            return y_byte < p_byte;
        }
    }
    false
}

/// Sign `payload` with `signing_key`. Returns the raw 64-byte signature.
pub fn sign(signing_key: &SigningKey, payload: &[u8]) -> [u8; SIGNATURE_LEN] {
    signing_key.sign(payload).to_bytes()
}

/// The bytes every registry signature covers: `label ‖ 0x00 ‖ SHA-256(bytes)`.
///
/// `label` is the `kind` of the signed document or statement (`registry.list`,
/// `registry.rank`, `node.list`, `app.release`, `app.key-rotation`); `bytes` are its exact
/// bytes as sent.
#[must_use]
pub fn signed_message(label: &str, bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(label.len() + 1 + 32);
    out.extend_from_slice(label.as_bytes());
    out.push(0);
    out.extend_from_slice(&Sha256::digest(bytes));
    out
}

/// Sign `bytes` under `label` (see [`signed_message`]) and return standard base64.
#[must_use]
pub fn sign_labeled(signing_key: &SigningKey, label: &str, bytes: &[u8]) -> String {
    BASE64.encode(sign(signing_key, &signed_message(label, bytes)))
}

/// Verify a standard base64 Ed25519 signature over `bytes` under `label` (see
/// [`signed_message`]).
pub fn verify_labeled(
    verifying_key: &VerifyingKey,
    sig_b64: &str,
    label: &str,
    bytes: &[u8],
) -> Result<(), String> {
    let raw = BASE64
        .decode(sig_b64.trim())
        .map_err(|_| format!("{label} signature is not valid base64"))?;
    let sig: [u8; SIGNATURE_LEN] = raw
        .try_into()
        .map_err(|_| format!("{label} signature is not 64 bytes"))?;
    verify(verifying_key, &sig, &signed_message(label, bytes))
        .map_err(|_| format!("{label} signature does not verify"))
}

/// Verify that `sig` is a strict Ed25519 signature over `payload` under `verifying_key`.
pub fn verify(
    verifying_key: &VerifyingKey,
    sig: &[u8; SIGNATURE_LEN],
    payload: &[u8],
) -> Result<(), ed25519_dalek::SignatureError> {
    let signature = Signature::from_bytes(sig);
    verifying_key.verify_strict(payload, &signature)
}

/// Envelope `key_id` for a verifying key: lowercase hex SHA-256 of its 32 bytes.
#[must_use]
pub fn key_id(verifying_key: &VerifyingKey) -> String {
    sha256_hex(&verifying_key.to_bytes())
}
