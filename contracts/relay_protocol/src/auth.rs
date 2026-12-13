//! Pure request signing and `nodeSignature` verification over [`crate::headers`].
//!
//! No I/O, no wall clock, no RNG: callers supply timestamps and fresh nonces.

use app_identity_crypto::{hex_lower, sign, verify, SigningKey, VerifyingKey};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use mutation_log::NodeKey;
use sha2::{Digest, Sha256};

use crate::{error_fields, headers, is_hex64, Refusal, PROTOCOL, SKEW_SECS};

/// Exact length of an unpadded base64url-encoded 64-byte Ed25519 signature.
const SIGNATURE_B64_LEN: usize = 86;

/// Inputs to sign one relay `POST` request.
#[derive(Clone, Copy, Debug)]
pub struct SignInput<'a> {
    /// Caller's Ed25519 public key, 64 lowercase hex.
    pub node_key: &'a str,
    /// Caller's device stream id, 64 lowercase hex.
    pub device_id: &'a str,
    /// Target database id, 64 lowercase hex.
    pub database_id: &'a str,
    /// Canonical route path (e.g. `Route::LogAppend.path()`).
    pub path: &'a str,
    /// Exact raw JSON request body bytes.
    pub body: &'a [u8],
    /// Unix timestamp in seconds when the request is signed.
    pub issued_at_secs: u64,
    /// Fresh 32-byte random nonce, 64 lowercase hex.
    pub nonce: &'a str,
}

/// Sign a relay `POST` request and return the 7 `X-LastDB-*` headers plus `content-type`.
#[must_use]
pub fn sign_request_headers(
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 8] {
    sign_for(PROTOCOL, key, input)
}

/// The message a request signature covers under `protocol`. `fields` are the node key, the
/// database id, the SHA-256 of the body in hex, the issue time and the nonce.
pub(crate) fn message_for(protocol: &str, path: &str, fields: [&str; 5]) -> String {
    let [node_key, database_id, body_sha256_hex, issued_at, nonce] = fields;
    format!("POST\n{path}\n{protocol}\n{node_key}\n{database_id}\n{body_sha256_hex}\n{issued_at}\n{nonce}")
}

/// [`sign_request_headers`] for a request that names `protocol`.
pub(crate) fn sign_for(
    protocol: &'static str,
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 8] {
    let issued_at = input.issued_at_secs.to_string();
    let body_hash = hex_lower(&Sha256::digest(input.body));
    let message = message_for(
        protocol,
        input.path,
        [
            input.node_key,
            input.database_id,
            &body_hash,
            &issued_at,
            input.nonce,
        ],
    );
    let sig = sign(key, message.as_bytes());
    let signature = URL_SAFE_NO_PAD.encode(sig);
    [
        (headers::PROTOCOL, protocol.to_owned()),
        (headers::NODE_KEY, input.node_key.to_owned()),
        (headers::DATABASE_ID, input.database_id.to_owned()),
        (headers::DEVICE_ID, input.device_id.to_owned()),
        (headers::ISSUED_AT, issued_at),
        (headers::NONCE, input.nonce.to_owned()),
        (headers::SIGNATURE, signature),
        ("content-type", "application/json".to_owned()),
    ]
}

/// The 7 `X-LastDB-*` request header values extracted from an incoming HTTP request.
#[derive(Clone, Copy, Debug, Default)]
pub struct RequestHeaders<'a> {
    /// `X-LastDB-Relay-Protocol`.
    pub protocol: Option<&'a str>,
    /// `X-LastDB-Node-Key`.
    pub node_key: Option<&'a str>,
    /// `X-LastDB-Database-Id`.
    pub database_id: Option<&'a str>,
    /// `X-LastDB-Device-Id`.
    pub device_id: Option<&'a str>,
    /// `X-LastDB-Issued-At`.
    pub issued_at: Option<&'a str>,
    /// `X-LastDB-Nonce`.
    pub nonce: Option<&'a str>,
    /// `X-LastDB-Signature`.
    pub signature: Option<&'a str>,
}

/// Authenticated caller extracted from a verified relay request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCaller {
    /// Verified Ed25519 public key of the caller.
    pub node_key: NodeKey,
    /// Signed `X-LastDB-Database-Id` (64 lowercase hex).
    pub database_id: String,
    /// Validated `X-LastDB-Device-Id` (64 lowercase hex).
    pub device_id: String,
    /// Signed `X-LastDB-Nonce` (64 lowercase hex), for replay detection.
    pub nonce: String,
}

impl VerifiedCaller {
    /// Ensure the signed `X-LastDB-Database-Id` header equals the body's `database_id`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` (field `database_id`) when they differ.
    pub fn check_database(&self, body_database_id: &str) -> Result<(), Refusal> {
        if self.database_id == body_database_id {
            Ok(())
        } else {
            Err(Refusal::invalid(error_fields::DATABASE_ID))
        }
    }
}

/// Verify the protocol's request headers ([`headers`]) over `path` and raw `body` at `now_secs`.
///
/// Enforces:
/// - `X-LastDB-Relay-Protocol` present (401 `relay_protocol`) and equal to [`PROTOCOL`]
///   (426 `request.protocol`)
/// - 64 lowercase hex on `node_key`, `database_id`, `device_id`, `nonce`
/// - Decimal `issued_at` within `±SKEW_SECS` of `now_secs`
/// - Non-weak Ed25519 `node_key` (`!vk.is_weak()`)
/// - Exact 86-character unpadded base64url signature verifying [`signed_message`] strictly.
///
/// # Errors
///
/// Returns a [`Refusal`] with the canonical HTTP status and wire field name.
pub fn verify_request(
    hdrs: &RequestHeaders<'_>,
    path: &str,
    body: &[u8],
    now_secs: u64,
) -> Result<VerifiedCaller, Refusal> {
    verify_for(PROTOCOL, hdrs, path, body, now_secs)
}

/// [`verify_request`] for a route served under `served`: a request that names another protocol
/// is answered 426.
pub(crate) fn verify_for(
    served: &str,
    hdrs: &RequestHeaders<'_>,
    path: &str,
    body: &[u8],
    now_secs: u64,
) -> Result<VerifiedCaller, Refusal> {
    let protocol = hdrs
        .protocol
        .ok_or_else(|| Refusal::unauthorized(error_fields::RELAY_PROTOCOL))?;
    if protocol != served {
        return Err(Refusal::upgrade_required(error_fields::REQUEST_PROTOCOL));
    }
    let node_key = hdrs
        .node_key
        .ok_or_else(|| Refusal::unauthorized(error_fields::NODE_KEY))?;
    let database_id = hdrs
        .database_id
        .ok_or_else(|| Refusal::unauthorized(error_fields::DATABASE_ID))?;
    let device_id = hdrs
        .device_id
        .ok_or_else(|| Refusal::unauthorized(error_fields::DEVICE_ID))?;
    let issued_at = hdrs
        .issued_at
        .ok_or_else(|| Refusal::unauthorized(error_fields::ISSUED_AT))?;
    let nonce = hdrs
        .nonce
        .ok_or_else(|| Refusal::unauthorized(error_fields::NONCE))?;
    let signature = hdrs
        .signature
        .ok_or_else(|| Refusal::unauthorized(error_fields::SIGNATURE))?;

    validate_formats(node_key, database_id, device_id, issued_at, nonce)?;
    check_skew(issued_at, now_secs)?;

    let key_bytes =
        decode_hex32(node_key).ok_or_else(|| Refusal::unauthorized(error_fields::NODE_KEY))?;
    let vk = VerifyingKey::from_bytes(&key_bytes)
        .map_err(|_| Refusal::unauthorized(error_fields::NODE_KEY))?;
    if vk.is_weak() {
        return Err(Refusal::unauthorized(error_fields::NODE_KEY));
    }
    let sig = decode_signature(signature)?;
    let body_hash = hex_lower(&Sha256::digest(body));
    let message = message_for(
        served,
        path,
        [node_key, database_id, &body_hash, issued_at, nonce],
    );
    verify(&vk, &sig, message.as_bytes())
        .map_err(|_| Refusal::unauthorized(error_fields::SIGNATURE))?;

    Ok(VerifiedCaller {
        node_key: NodeKey::from_bytes(key_bytes),
        database_id: database_id.to_owned(),
        device_id: device_id.to_owned(),
        nonce: nonce.to_owned(),
    })
}

fn validate_formats(
    node_key: &str,
    database_id: &str,
    device_id: &str,
    issued_at: &str,
    nonce: &str,
) -> Result<(), Refusal> {
    if !is_hex64(node_key) {
        return Err(Refusal::unauthorized(error_fields::NODE_KEY));
    }
    if !is_hex64(database_id) {
        return Err(Refusal::unauthorized(error_fields::DATABASE_ID));
    }
    if !is_hex64(device_id) {
        return Err(Refusal::unauthorized(error_fields::DEVICE_ID));
    }
    if issued_at.is_empty()
        || issued_at.len() > 20
        || !issued_at.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Refusal::unauthorized(error_fields::ISSUED_AT));
    }
    if !is_hex64(nonce) {
        return Err(Refusal::unauthorized(error_fields::NONCE));
    }
    Ok(())
}

fn check_skew(issued_at: &str, now_secs: u64) -> Result<(), Refusal> {
    let issued: u64 = issued_at
        .parse()
        .map_err(|_| Refusal::unauthorized(error_fields::ISSUED_AT))?;
    let earliest = now_secs.saturating_sub(SKEW_SECS);
    let latest = now_secs.saturating_add(SKEW_SECS);
    if issued < earliest || issued > latest {
        return Err(Refusal::unauthorized(error_fields::ISSUED_AT));
    }
    Ok(())
}

fn decode_signature(sig: &str) -> Result<[u8; 64], Refusal> {
    if sig.len() != SIGNATURE_B64_LEN {
        return Err(Refusal::unauthorized(error_fields::SIGNATURE));
    }
    let raw = URL_SAFE_NO_PAD
        .decode(sig.as_bytes())
        .map_err(|_| Refusal::unauthorized(error_fields::SIGNATURE))?;
    raw.try_into()
        .map_err(|_| Refusal::unauthorized(error_fields::SIGNATURE))
}

/// Decode 64 lowercase hexadecimal characters into 32 bytes.
#[must_use]
pub fn decode_hex32(s: &str) -> Option<[u8; 32]> {
    if !is_hex64(s) {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in s.as_bytes().chunks(2).enumerate() {
        let hi = from_hex(chunk[0])?;
        let lo = from_hex(chunk[1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

const fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}
