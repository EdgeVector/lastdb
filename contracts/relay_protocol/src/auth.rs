//! Pure request signing and `nodeSignature` verification over [`crate::headers`].
//!
//! No I/O, no wall clock, no RNG: callers supply timestamps and fresh nonces.

use app_identity_crypto::{hex_lower, sign, verify, SigningKey, VerifyingKey};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use mutation_log::NodeKey;
use sha2::{Digest, Sha256};

use crate::{error_fields, headers, is_hex64, Refusal, PROTOCOL, REQUEST_LABEL, SKEW_SECS};

/// Exact length of an unpadded base64url-encoded 64-byte Ed25519 signature.
const SIGNATURE_B64_LEN: usize = 86;

/// Inputs to sign one relay `POST` request.
#[derive(Clone, Copy, Debug)]
pub struct SignInput<'a> {
    /// Caller's Ed25519 public key, 64 lowercase hex.
    pub signer: &'a str,
    /// The host the request is sent to, as [`request_host`] reads it from the relay's base URL
    /// (the `cloud_api` host of the node's environment, or `127.0.0.1:8080`). The signature
    /// covers it, so a request signed for one relay (DEV) does not verify at another (PROD).
    pub host: &'a str,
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

/// Sign a relay `POST` request and return the 6 `X-LastDB-*` headers plus `content-type`.
#[must_use]
pub fn sign_request_headers(
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 7] {
    sign_request_headers_with_file(key, input, None)
}

/// Sign the usual headers, binding the optional file header to this exact request.
/// The caller sends the same value in [`headers::FILE_NAME`] alongside these headers.
#[must_use]
pub fn sign_request_headers_with_file(
    key: &SigningKey,
    input: &SignInput<'_>,
    file_name: Option<&str>,
) -> [(&'static str, String); 7] {
    let protocol = PROTOCOL;
    let issued_at_secs = input.issued_at_secs.to_string();
    let body_hash = hex_lower(&Sha256::digest(input.body));
    let message = message_for(
        &host_of(input.host),
        input.path,
        [
            input.signer,
            input.database_id,
            &body_hash,
            &issued_at_secs,
            input.nonce,
        ],
    );
    let sig = sign(key, &labelled(&message, file_name));
    let signature = URL_SAFE_NO_PAD.encode(sig);
    [
        (headers::PROTOCOL, protocol.to_owned()),
        (headers::SIGNER, input.signer.to_owned()),
        (headers::DATABASE_ID, input.database_id.to_owned()),
        (headers::ISSUED_AT_SECS, issued_at_secs),
        (headers::NONCE, input.nonce.to_owned()),
        (headers::SIGNATURE, signature),
        ("content-type", "application/json".to_owned()),
    ]
}

/// The message of a request. `fields` are the signer, the database id, the SHA-256 of the
/// body in hex, the issue time and the nonce.
pub(crate) fn message_for(host: &str, path: &str, fields: [&str; 5]) -> String {
    let [signer, database_id, body_sha256_hex, issued_at_secs, nonce] = fields;
    format!(
        "POST\n{host}\n{path}\n{signer}\n{database_id}\n{body_sha256_hex}\n{issued_at_secs}\n{nonce}"
    )
}

/// The host a request signature covers: lowercase, as the client and the relay both write it.
fn host_of(host: &str) -> String {
    host.to_ascii_lowercase()
}

/// The host of a relay base URL as a request signature covers it: the authority after
/// `https://` or `http://`, without user information, lowercase, and without the default port
/// of its scheme (`:443`, `:80`). This is the value of the HTTP `Host` header a client sends.
/// `None` for a URL of another scheme or with no host.
#[must_use]
pub fn request_host(base_url: &str) -> Option<String> {
    let (rest, default_port) = if let Some(rest) = base_url.strip_prefix("https://") {
        (rest, ":443")
    } else if let Some(rest) = base_url.strip_prefix("http://") {
        (rest, ":80")
    } else {
        return None;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let authority = authority.rsplit('@').next().unwrap_or_default();
    let host = authority.to_ascii_lowercase();
    let host = host.strip_suffix(default_port).unwrap_or(&host).to_owned();
    (!host.is_empty()).then_some(host)
}

/// The bytes a request signature covers: `label ‖ 0x00 ‖ message`, the Unified signing rule.
fn labelled(message: &str, file_name: Option<&str>) -> Vec<u8> {
    let mut signed = Vec::with_capacity(REQUEST_LABEL.len() + 1 + message.len());
    signed.extend_from_slice(REQUEST_LABEL.as_bytes());
    signed.push(0);
    signed.extend_from_slice(message.as_bytes());
    if let Some(name) = file_name {
        signed.push(b'\n');
        signed.extend_from_slice(headers::FILE_NAME.as_bytes());
        signed.push(b':');
        signed.extend_from_slice(name.as_bytes());
    }
    signed
}

/// The 6 `X-LastDB-*` request header values extracted from an incoming HTTP request.
#[derive(Clone, Copy, Debug, Default)]
pub struct RequestHeaders<'a> {
    /// `X-LastDB-Relay-Protocol`.
    pub protocol: Option<&'a str>,
    /// `X-LastDB-Signer`.
    pub signer: Option<&'a str>,
    /// `X-LastDB-Database-Id`.
    pub database_id: Option<&'a str>,
    /// `X-LastDB-Issued-At`.
    pub issued_at_secs: Option<&'a str>,
    /// `X-LastDB-Nonce`.
    pub nonce: Option<&'a str>,
    /// `X-LastDB-Signature`.
    pub signature: Option<&'a str>,
}

/// Authenticated caller extracted from a verified relay request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCaller {
    /// Verified Ed25519 public key of the caller.
    pub signer: NodeKey,
    /// Signed `X-LastDB-Database-Id` (64 lowercase hex).
    pub database_id: String,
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

/// Verify the protocol's request headers ([`headers`]) over `host`, `path` and raw `body` at
/// `now_secs`. `host` is the host this relay was reached at, from a source the relay trusts
/// (the domain name its gateway reports, or the `Host` header of a local relay).
///
/// Enforces:
/// - `X-LastDB-Relay-Protocol` present (401 `relay_protocol`) and equal to [`PROTOCOL`]
///   (426 `request.protocol`)
/// - 64 lowercase hex on `signer`, `database_id`, `nonce`
/// - Decimal `issued_at_secs` within `±SKEW_SECS` of `now_secs`
/// - Non-weak Ed25519 `signer` (`!vk.is_weak()`)
/// - Exact 86-character unpadded base64url signature verifying
///   `"cloud.request" ‖ 0x00 ‖` [`signed_message`] strictly.
///
/// # Errors
///
/// Returns a [`Refusal`] with the canonical HTTP status and wire field name.
pub fn verify_request(
    hdrs: &RequestHeaders<'_>,
    host: &str,
    path: &str,
    body: &[u8],
    now_secs: u64,
) -> Result<VerifiedCaller, Refusal> {
    verify_request_with_file(hdrs, host, path, body, now_secs, None)
}

/// Verify the request including the optional [`headers::FILE_NAME`] header.
///
/// # Errors
///
/// As for [`verify_request`], also rejecting a malformed filename or a different route.
pub fn verify_request_with_file(
    hdrs: &RequestHeaders<'_>,
    host: &str,
    path: &str,
    body: &[u8],
    now_secs: u64,
    file_name: Option<&str>,
) -> Result<VerifiedCaller, Refusal> {
    let named_put =
        path == crate::Route::BlobPut.path() || path == crate::Route::AttachmentPut.path();
    if file_name.is_some_and(|name| !named_put || !is_hex64(name)) {
        return Err(Refusal::invalid(error_fields::FILE_NAME));
    }
    let served = PROTOCOL;
    let protocol = hdrs
        .protocol
        .ok_or_else(|| Refusal::unauthorized(error_fields::RELAY_PROTOCOL))?;
    if protocol != served {
        return Err(Refusal::upgrade_required(error_fields::REQUEST_PROTOCOL));
    }
    let signer = hdrs
        .signer
        .ok_or_else(|| Refusal::unauthorized(error_fields::SIGNER))?;
    let database_id = hdrs
        .database_id
        .ok_or_else(|| Refusal::unauthorized(error_fields::DATABASE_ID))?;
    let issued_at_secs = hdrs
        .issued_at_secs
        .ok_or_else(|| Refusal::unauthorized(error_fields::ISSUED_AT_SECS))?;
    let nonce = hdrs
        .nonce
        .ok_or_else(|| Refusal::unauthorized(error_fields::NONCE))?;
    let signature = hdrs
        .signature
        .ok_or_else(|| Refusal::unauthorized(error_fields::SIGNATURE))?;

    validate_formats(signer, database_id, issued_at_secs, nonce)?;
    check_skew(issued_at_secs, now_secs)?;

    let key_bytes =
        decode_hex32(signer).ok_or_else(|| Refusal::unauthorized(error_fields::SIGNER))?;
    let vk = VerifyingKey::from_bytes(&key_bytes)
        .map_err(|_| Refusal::unauthorized(error_fields::SIGNER))?;
    if vk.is_weak() {
        return Err(Refusal::unauthorized(error_fields::SIGNER));
    }
    let sig = decode_signature(signature)?;
    let body_hash = hex_lower(&Sha256::digest(body));
    let message = message_for(
        &host_of(host),
        path,
        [signer, database_id, &body_hash, issued_at_secs, nonce],
    );
    verify(&vk, &sig, &labelled(&message, file_name))
        .map_err(|_| Refusal::unauthorized(error_fields::SIGNATURE))?;

    Ok(VerifiedCaller {
        signer: NodeKey::from_bytes(key_bytes),
        database_id: database_id.to_owned(),
        nonce: nonce.to_owned(),
    })
}

fn validate_formats(
    signer: &str,
    database_id: &str,
    issued_at_secs: &str,
    nonce: &str,
) -> Result<(), Refusal> {
    if !is_hex64(signer) {
        return Err(Refusal::unauthorized(error_fields::SIGNER));
    }
    if !is_hex64(database_id) {
        return Err(Refusal::unauthorized(error_fields::DATABASE_ID));
    }
    if issued_at_secs.is_empty()
        || issued_at_secs.len() > 20
        || !issued_at_secs.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Refusal::unauthorized(error_fields::ISSUED_AT_SECS));
    }
    if !is_hex64(nonce) {
        return Err(Refusal::unauthorized(error_fields::NONCE));
    }
    Ok(())
}

fn check_skew(issued_at_secs: &str, now_secs: u64) -> Result<(), Refusal> {
    let issued: u64 = issued_at_secs
        .parse()
        .map_err(|_| Refusal::unauthorized(error_fields::ISSUED_AT_SECS))?;
    let earliest = now_secs.saturating_sub(SKEW_SECS);
    let latest = now_secs.saturating_add(SKEW_SECS);
    if issued < earliest || issued > latest {
        return Err(Refusal::unauthorized(error_fields::ISSUED_AT_SECS));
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
