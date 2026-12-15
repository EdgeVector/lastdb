//! Signed document envelopes: the atomic `{ payload, signature }` object and the detached
//! `.sig` envelope.
//!
//! A signature is Ed25519 over `label ‖ 0x00 ‖ SHA-256(payload)` ([`crate::signed_message`]),
//! where `label` is the `kind` of the document the reader asked for. The reader picks the key
//! whose id the envelope names from its pinned keys, verifies the exact payload bytes, and only
//! then parses them.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use ed25519_dalek::VerifyingKey;

use crate::{key_id, sha256_hex, verify_labeled, MAX_LIST_BYTES};

/// Detached Ed25519 signature envelope of a signed list, rank or node release list.
pub use lastdb_cloud_api::registry::IndexSignatureEnvelope;

/// Atomic `{ payload, signature }` signed object (`releases.signed.json`, `rank.signed.json`).
pub use lastdb_cloud_api::registry::SignedInterfaceListEnvelope as SignedIndexEnvelope;

/// Largest atomic `{ payload, signature }` object accepted, in bytes.
pub const MAX_SIGNED_INDEX_BYTES: usize = lastdb_cloud_api::registry::MAX_SIGNED_INDEX_OBJECT_BYTES;

/// Largest detached signature envelope accepted before JSON parsing, in bytes (4 KiB).
pub const MAX_SIGNATURE_ENVELOPE_BYTES: usize = 4096;

/// Decode an atomic `{ payload, signature }` object into its raw payload bytes and its
/// signature, enforcing the envelope cap and the list payload cap.
pub fn decode_signed_bundle(
    envelope_bytes: &[u8],
) -> Result<(Vec<u8>, IndexSignatureEnvelope), String> {
    decode_signed_bundle_with_limit(envelope_bytes, MAX_LIST_BYTES)
}

/// Decode an atomic `{ payload, signature }` object into its raw payload bytes and its
/// signature, enforcing the envelope cap and `max_payload_bytes`.
pub fn decode_signed_bundle_with_limit(
    envelope_bytes: &[u8],
    max_payload_bytes: usize,
) -> Result<(Vec<u8>, IndexSignatureEnvelope), String> {
    if envelope_bytes.len() > MAX_SIGNED_INDEX_BYTES {
        return Err(format!(
            "signed object exceeds {MAX_SIGNED_INDEX_BYTES} bytes"
        ));
    }
    let bundle: SignedIndexEnvelope = serde_json::from_slice(envelope_bytes)
        .map_err(|e| format!("invalid signed object: {e}"))?;
    let bytes = BASE64
        .decode(bundle.payload)
        .map_err(|_| "signed object payload is not base64".to_string())?;
    if bytes.len() > max_payload_bytes {
        return Err(format!("signed payload exceeds {max_payload_bytes} bytes"));
    }
    Ok((bytes, bundle.signature))
}

/// Verify `payload_bytes` against `signature` under `label`, with the key among `trust` whose
/// id the signature names.
pub fn verify_signed_bytes(
    trust: &[VerifyingKey],
    label: &str,
    payload_bytes: &[u8],
    signature: &IndexSignatureEnvelope,
) -> Result<(), String> {
    if signature.alg != "ed25519" {
        return Err(format!(
            "signature alg is '{}', expected ed25519",
            signature.alg
        ));
    }
    let key = trust
        .iter()
        .find(|key| key_id(key) == signature.key_id)
        .ok_or_else(|| {
            format!(
                "{label} is signed by key {}, which this build does not pin",
                signature.key_id
            )
        })?;
    let digest = sha256_hex(payload_bytes);
    if signature.payload_sha256 != digest {
        return Err(format!(
            "{label} bytes hash to {digest} but the signature names {}",
            signature.payload_sha256
        ));
    }
    verify_labeled(key, &signature.sig, label, payload_bytes)
}

/// Decode and authenticate an atomic `{ payload, signature }` object under `label`, enforcing
/// `max_payload_bytes`. Returns the exact verified payload bytes.
pub fn verify_index_envelope(
    envelope_bytes: &[u8],
    trust: &[VerifyingKey],
    label: &str,
    max_payload_bytes: usize,
) -> Result<Vec<u8>, String> {
    let (bytes, signature) = decode_signed_bundle_with_limit(envelope_bytes, max_payload_bytes)?;
    verify_signed_bytes(trust, label, &bytes, &signature)?;
    Ok(bytes)
}

/// Authenticate raw `payload_bytes` against a detached `.sig` envelope under `label`,
/// enforcing `max_payload_bytes` and the 4 KiB signature envelope cap.
pub fn verify_detached_index_signature(
    payload_bytes: &[u8],
    sig_envelope_bytes: &[u8],
    trust: &[VerifyingKey],
    label: &str,
    max_payload_bytes: usize,
) -> Result<(), String> {
    if sig_envelope_bytes.len() > MAX_SIGNATURE_ENVELOPE_BYTES {
        return Err("signature envelope exceeds 4 KiB".into());
    }
    if payload_bytes.len() > max_payload_bytes {
        return Err(format!("{label} exceeds {max_payload_bytes} bytes"));
    }
    let signature: IndexSignatureEnvelope = serde_json::from_slice(sig_envelope_bytes)
        .map_err(|e| format!("invalid signature envelope: {e}"))?;
    verify_signed_bytes(trust, label, payload_bytes, &signature)
}
