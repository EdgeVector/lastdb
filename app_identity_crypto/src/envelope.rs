//! Canonical KMS-signed index envelope and detached `.sig` verifier.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use ed25519_dalek::VerifyingKey;

use crate::{key_id, sha256_hex, verify, verifying_key_from_base64, MAX_LIST_BYTES, SIGNATURE_LEN};

/// Detached KMS Ed25519 signature envelope authenticating signed index, rank,
/// and node release objects.
pub use exemem_cloud_api::registry::IndexSignatureEnvelope;

/// Atomic `{ payload, signature }` KMS-signed index envelope (`releases.signed.json`,
/// `rank.signed.json`).
pub use exemem_cloud_api::registry::SignedInterfaceListEnvelope as SignedIndexEnvelope;

/// Largest atomic `{ payload, signature }` signed index envelope accepted, in bytes (3 MiB).
pub const MAX_SIGNED_INDEX_BYTES: usize =
    exemem_cloud_api::registry::MAX_SIGNED_INDEX_OBJECT_BYTES;

/// Largest detached index signature envelope accepted before JSON parsing, in bytes (4 KiB).
pub const MAX_SIGNATURE_ENVELOPE_BYTES: usize = 4096;

/// Decode an atomic `{ payload, signature }` signed index envelope into its raw
/// payload bytes and detached signature metadata, enforcing the 3 MiB envelope cap
/// and the 2 MiB decoded payload cap.
pub fn decode_signed_bundle(
    envelope_bytes: &[u8],
) -> Result<(Vec<u8>, IndexSignatureEnvelope), String> {
    decode_signed_bundle_with_limit(envelope_bytes, MAX_LIST_BYTES)
}

/// Decode an atomic `{ payload, signature }` signed index envelope into its raw
/// payload bytes and detached signature metadata, enforcing the 3 MiB envelope cap
/// and `max_payload_bytes`.
pub fn decode_signed_bundle_with_limit(
    envelope_bytes: &[u8],
    max_payload_bytes: usize,
) -> Result<(Vec<u8>, IndexSignatureEnvelope), String> {
    if envelope_bytes.len() > MAX_SIGNED_INDEX_BYTES {
        return Err("signed index bundle exceeds 3 MiB".into());
    }
    let bundle: SignedIndexEnvelope = serde_json::from_slice(envelope_bytes)
        .map_err(|e| format!("invalid signed index bundle: {e}"))?;
    let bytes = BASE64
        .decode(bundle.payload)
        .map_err(|_| "signed index bundle payload is not base64".to_string())?;
    if bytes.len() > max_payload_bytes {
        if max_payload_bytes == MAX_LIST_BYTES {
            return Err("signed index payload exceeds 2 MiB".into());
        }
        return Err(format!(
            "signed index payload exceeds {max_payload_bytes} bytes"
        ));
    }
    Ok((bytes, bundle.signature))
}

/// Verify `payload_bytes` against `signature` and `trust`.
///
/// The Ed25519 signature covers the lowercase hex SHA-256 of `payload_bytes`
/// (ASCII UTF-8 bytes), matching the KMS envelope used for `v1/lists` and `v1/rank`.
pub fn verify_signed_bytes(
    trust: &VerifyingKey,
    payload_bytes: &[u8],
    signature: &IndexSignatureEnvelope,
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

/// Decode and authenticate an atomic `{ payload, signature }` KMS-signed index
/// envelope against a parsed [`VerifyingKey`], enforcing `max_payload_bytes`.
pub fn verify_index_envelope_with_key(
    envelope_bytes: &[u8],
    trust: &VerifyingKey,
    max_payload_bytes: usize,
) -> Result<Vec<u8>, String> {
    let (bytes, signature) = decode_signed_bundle_with_limit(envelope_bytes, max_payload_bytes)?;
    verify_signed_bytes(trust, &bytes, &signature)?;
    Ok(bytes)
}

/// Decode and authenticate an atomic `{ payload, signature }` KMS-signed index
/// envelope against a base64-encoded Ed25519 public key, enforcing
/// `max_payload_bytes`.
pub fn verify_index_envelope(
    envelope_bytes: &[u8],
    trusted_public_key_b64: &str,
    max_payload_bytes: usize,
) -> Result<Vec<u8>, String> {
    let trust = parse_trusted_key(trusted_public_key_b64)?;
    verify_index_envelope_with_key(envelope_bytes, &trust, max_payload_bytes)
}

/// Authenticate raw `payload_bytes` against a detached JSON `.sig` envelope and
/// parsed [`VerifyingKey`], enforcing `max_payload_bytes` and the 4 KiB
/// signature envelope cap.
pub fn verify_detached_index_signature_with_key(
    payload_bytes: &[u8],
    sig_envelope_bytes: &[u8],
    trust: &VerifyingKey,
    max_payload_bytes: usize,
) -> Result<(), String> {
    if sig_envelope_bytes.len() > MAX_SIGNATURE_ENVELOPE_BYTES {
        return Err("index signature envelope exceeds 4 KiB".into());
    }
    if payload_bytes.len() > max_payload_bytes {
        return Err(format!("index payload exceeds {max_payload_bytes} bytes"));
    }
    let signature: IndexSignatureEnvelope = serde_json::from_slice(sig_envelope_bytes)
        .map_err(|e| format!("invalid index signature envelope: {e}"))?;
    verify_signed_bytes(trust, payload_bytes, &signature)
}

/// Authenticate raw `payload_bytes` against a detached JSON `.sig` envelope and
/// base64-encoded Ed25519 public key, enforcing [`MAX_LIST_BYTES`] and the
/// 4 KiB signature envelope cap.
pub fn verify_detached_index_signature(
    payload_bytes: &[u8],
    sig_envelope_bytes: &[u8],
    trusted_public_key_b64: &str,
) -> Result<(), String> {
    let trust = parse_trusted_key(trusted_public_key_b64)?;
    verify_detached_index_signature_with_key(
        payload_bytes,
        sig_envelope_bytes,
        &trust,
        MAX_LIST_BYTES,
    )
}

fn parse_trusted_key(trusted_public_key_b64: &str) -> Result<VerifyingKey, String> {
    verifying_key_from_base64(trusted_public_key_b64)
        .map_err(|e| format!("invalid trusted index public key: {e}"))
}
