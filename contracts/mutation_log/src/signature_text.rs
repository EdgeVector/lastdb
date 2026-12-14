//! The text form of a raw Ed25519 signature: base64url without padding, 86 characters.
//!
//! A frame carries its signature as raw bytes. This text form is for the signed statements
//! outside the log that carry a signature in JSON (the mailbox).

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use thiserror::Error;

/// The text is not base64url without padding of 64 bytes.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("signature must be base64url (no pad) encoding 64 bytes (86 chars)")]
pub struct SignatureTextError;

/// Decode a signature text (base64url, no pad, 86 chars → 64 bytes).
pub fn decode_signature_b64url(s: &str) -> Result<[u8; 64], SignatureTextError> {
    if s.len() != 86 {
        return Err(SignatureTextError);
    }
    let raw = URL_SAFE_NO_PAD
        .decode(s.as_bytes())
        .map_err(|_| SignatureTextError)?;
    raw.try_into().map_err(|_| SignatureTextError)
}

/// Encode a raw 64-byte signature as base64url with no padding (86 chars).
#[must_use]
pub fn encode_signature_b64url(sig: &[u8; 64]) -> String {
    URL_SAFE_NO_PAD.encode(sig)
}
