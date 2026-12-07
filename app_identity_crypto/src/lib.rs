//! Shared Ed25519, JCS (RFC 8785), and signed registry-list helpers for
//! `lastdb_node`.
#![warn(missing_docs)]

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use ed25519_dalek::{Signature, Signer};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

mod access;
mod delegation;
mod dependencies;
mod list;
mod list_compat;
mod revocation;
mod rotation;
mod tarball;

pub use access::{
    access_well_formed, registration_value, unknown_extensions, Access, SchemaSet, ALL_SCHEMAS,
    KNOWN_EXTENSIONS,
};
pub use delegation::{
    delegation_statement, sign_delegation, verify_delegation, PublisherDelegation,
    PUBLISHER_DELEGATION_KIND,
};
pub use dependencies::{
    compare_versions, dependency_satisfies, npm_satisfies, valid_app_version, Dependencies,
    DependencyDeclaration, DependencyRequirements,
};
pub use ed25519_dalek::{SigningKey, VerifyingKey};
pub use exemem_cloud_api::registry::IndexSignatureEnvelope as IndexSignature;
pub use list::{
    github_repo, interface_list_path, load_interface_list, load_interface_list_bundle,
    load_interface_list_detailed, valid_app_id, valid_dependencies, valid_source, validate_channel,
    InterfaceList, ListEntry, LoadedInterfaceList, MAX_DEPENDENCIES,
};
pub use list_compat::IncompatibleEntry;
pub use revocation::{
    is_entry_revoked, matching_revocation, revocation_matches_entry, revocation_statement,
    sign_revocation, validate_revocation_target, verify_revocation, AppRevocationStatement,
    AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation, APP_REVOCATION_KIND,
    MAX_REVOCATION_REASON_LEN,
};
pub use rotation::{
    has_unrevoked_rotation_path, key_rotation_statement, sign_key_rotation, verify_key_rotation,
    AppKeyRotationStatement, SignedAppKeyRotation, APP_KEY_ROTATION_KIND, MAX_KEY_ROTATION_HOPS,
};
pub use tarball::{
    sign_tarball, tarball_key, tarball_statement, valid_sha256_hex, verify_tarball_meta,
    RegistryTarballMeta, APP_TARBALL_KIND, MAX_APP_TARBALL_BYTES,
};

const PUBLIC_KEY_LEN: usize = ed25519_dalek::PUBLIC_KEY_LENGTH;
pub(crate) const SIGNATURE_LEN: usize = ed25519_dalek::SIGNATURE_LENGTH;

/// The channels a registry list can name.
pub const LIST_CHANNELS: [&str; 2] = ["stable", "next"];

/// The largest list (or list signature) a reader accepts, in bytes.
pub const MAX_LIST_BYTES: usize = exemem_cloud_api::registry::MAX_INDEX_OBJECT_BYTES;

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

/// Decode an atomic `{ payload, signature }` signed index envelope into its raw
/// JSON bytes and detached signature metadata, enforcing the 3 MiB envelope cap.
pub fn decode_signed_bundle(envelope_bytes: &[u8]) -> Result<(Vec<u8>, IndexSignature), String> {
    if envelope_bytes.len() > exemem_cloud_api::registry::MAX_SIGNED_INDEX_OBJECT_BYTES {
        return Err("signed index bundle exceeds 3 MiB".into());
    }
    let bundle: exemem_cloud_api::registry::SignedInterfaceListEnvelope =
        serde_json::from_slice(envelope_bytes)
            .map_err(|e| format!("invalid signed index bundle: {e}"))?;
    let bytes = BASE64
        .decode(bundle.payload)
        .map_err(|_| "signed index bundle payload is not base64".to_string())?;
    if bytes.len() > MAX_LIST_BYTES {
        return Err("signed index payload exceeds 2 MiB".into());
    }
    Ok((bytes, bundle.signature))
}

/// Verify a registry list or rank document against the pinned list key.
///
/// The signature covers the hex SHA-256 of `payload_bytes` (UTF-8), matching
/// the KMS envelope used for `v1/lists` and `v1/rank`.
pub fn verify_signed_bytes(
    trust: &VerifyingKey,
    payload_bytes: &[u8],
    signature: &IndexSignature,
) -> Result<(), String> {
    if signature.alg != "ed25519" {
        return Err(format!(
            "index signature alg is '{}', expected ed25519",
            signature.alg
        ));
    }
    let expected_key_id = key_id(trust);
    if signature.key_id != expected_key_id {
        return Err(format!(
            "index is signed by key {} but this binary trusts {}",
            signature.key_id, expected_key_id
        ));
    }
    let digest = sha256_hex(payload_bytes);
    if signature.payload_sha256 != digest {
        return Err(format!(
            "index bytes hash to {digest} but the signature names {}",
            signature.payload_sha256
        ));
    }
    let raw = BASE64
        .decode(signature.sig.trim())
        .map_err(|e| format!("index signature is not valid base64: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw
        .try_into()
        .map_err(|_| "index signature is not 64 bytes".to_string())?;
    verify(trust, &sig, digest.as_bytes())
        .map_err(|_| "index signature does not verify".to_string())
}
