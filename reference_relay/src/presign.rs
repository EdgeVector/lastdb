//! HMAC-signed upload and download URLs served by this same process, scoped by `database_id`.

use app_identity_crypto::hex_lower;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use relay_protocol::error_fields;

use crate::error::{ApiError, ApiResult};

type HmacSha256 = Hmac<Sha256>;

const TTL_MS: u64 = 900_000;

/// The path prefix of a presigned upload, `{BLOB_UPLOAD_PATH}/{database_id}/{token}`, and of a
/// presigned download, `{BLOB_BYTES_PATH}/{database_id}/{blob_id}`. These are this reference
/// relay's stand-in for an object store (a hosted relay presigns its object store's URLs
/// instead). They are not routes of the relay protocol (`relay_protocol::Route`), and no request
/// signature covers them: the HMAC query of the presigned URL does.
pub(crate) const BLOB_UPLOAD_PATH: &str = relay_protocol::relay_path!("blob/upload");
/// See [`BLOB_UPLOAD_PATH`].
pub(crate) const BLOB_BYTES_PATH: &str = relay_protocol::relay_path!("blob/bytes");

#[derive(Clone, Copy)]
struct SignedTarget<'a> {
    method: &'a str,
    database_id: &'a str,
    resource: &'a str,
}

/// Use the requested loopback origin for this relay's local object store, including
/// when the node reaches the listener through a loopback port forward.
pub(crate) fn blob_origin(
    listen_addr: std::net::SocketAddr,
    headers: &axum::http::HeaderMap,
) -> String {
    if listen_addr.ip().is_loopback() {
        let authority = headers
            .get(axum::http::header::HOST)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<axum::http::uri::Authority>().ok());
        if let Some(host) = authority {
            let name = host.host();
            let ip = name
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>();
            if !host.as_str().contains('@')
                && (name.eq_ignore_ascii_case("localhost")
                    || ip.is_ok_and(|ip| ip == listen_addr.ip()))
            {
                return format!("http://{host}");
            }
        }
    }
    format!("http://{listen_addr}")
}

/// Build a short-lived download URL for `(database_id, blob_id)` under `public_base`.
pub(crate) fn make_get_url(
    public_base: &str,
    secret: &[u8],
    database_id: &str,
    blob_id: &str,
    now_ms: u64,
) -> (String, u64) {
    let expires_at_ms = now_ms.saturating_add(TTL_MS);
    let sig = sign(
        secret,
        SignedTarget {
            method: "get",
            database_id,
            resource: blob_id,
        },
        expires_at_ms,
    );
    let url =
        format!("{public_base}{BLOB_BYTES_PATH}/{database_id}/{blob_id}?e={expires_at_ms}&s={sig}");
    (url, expires_at_ms)
}

/// Build a signed upload URL for a `(database_id, token)` staging claim.
pub(crate) fn make_put_url(
    public_base: &str,
    secret: &[u8],
    database_id: &str,
    token: &str,
    now_ms: u64,
) -> (String, u64) {
    let expires_at_ms = now_ms.saturating_add(TTL_MS);
    let sig = sign(
        secret,
        SignedTarget {
            method: "put",
            database_id,
            resource: token,
        },
        expires_at_ms,
    );
    let url =
        format!("{public_base}{BLOB_UPLOAD_PATH}/{database_id}/{token}?e={expires_at_ms}&s={sig}");
    (url, expires_at_ms)
}

/// What an upload of a Direct Sync object is signed for besides its key.
pub(crate) fn object_claim(bytes: u64, checksum: &str) -> String {
    format!("{bytes}|{checksum}")
}

/// Build a signed upload URL for one Direct Sync object. It names the headers that the signature
/// covers the way an object store does, because a node checks that list.
pub(crate) fn make_object_url(
    public_base: &str,
    secret: &[u8],
    key: &str,
    claim: &str,
    now_ms: u64,
) -> (String, u64) {
    let expires_at_ms = now_ms.saturating_add(TTL_MS);
    let sig = sign(secret, object_target(key, claim), expires_at_ms);
    let path = crate::cloud_log::OBJECT_UPLOAD_PATH;
    let url = format!(
        "{public_base}{path}/{key}?e={expires_at_ms}&s={sig}\
         &X-Amz-SignedHeaders=content-length;if-none-match;x-amz-checksum-sha256"
    );
    (url, expires_at_ms)
}

/// Reject an expired or forged upload signature of a Direct Sync object.
pub(crate) fn check_object(
    secret: &[u8],
    key: &str,
    claim: &str,
    expires_at_ms: u64,
    sig: &str,
    now_ms: u64,
) -> ApiResult<()> {
    verify_target(
        secret,
        object_target(key, claim),
        expires_at_ms,
        sig,
        now_ms,
    )
}

fn object_target<'a>(key: &'a str, claim: &'a str) -> SignedTarget<'a> {
    SignedTarget {
        method: "object",
        database_id: key,
        resource: claim,
    }
}

/// Reject an expired or forged download signature.
pub(crate) fn check_get(
    secret: &[u8],
    database_id: &str,
    blob_id: &str,
    expires_at_ms: u64,
    sig: &str,
    now_ms: u64,
) -> ApiResult<()> {
    verify_target(
        secret,
        SignedTarget {
            method: "get",
            database_id,
            resource: blob_id,
        },
        expires_at_ms,
        sig,
        now_ms,
    )
}

/// Reject an expired or forged upload signature.
pub(crate) fn check_put(
    secret: &[u8],
    database_id: &str,
    token: &str,
    expires_at_ms: u64,
    sig: &str,
    now_ms: u64,
) -> ApiResult<()> {
    verify_target(
        secret,
        SignedTarget {
            method: "put",
            database_id,
            resource: token,
        },
        expires_at_ms,
        sig,
        now_ms,
    )
}

fn verify_target(
    secret: &[u8],
    target: SignedTarget<'_>,
    expires_at_ms: u64,
    sig: &str,
    now_ms: u64,
) -> ApiResult<()> {
    if now_ms > expires_at_ms {
        return Err(ApiError::unauthorized(error_fields::EXPIRES_AT_MS));
    }
    let raw = URL_SAFE_NO_PAD
        .decode(sig.as_bytes())
        .map_err(|_| ApiError::unauthorized(error_fields::SIGNATURE))?;
    let mac = build_mac(secret, target, expires_at_ms);
    mac.verify_slice(&raw)
        .map_err(|_| ApiError::unauthorized(error_fields::SIGNATURE))
}

fn sign(secret: &[u8], target: SignedTarget<'_>, expires_at_ms: u64) -> String {
    let mac = build_mac(secret, target, expires_at_ms);
    URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn build_mac(secret: &[u8], target: SignedTarget<'_>, expires_at_ms: u64) -> HmacSha256 {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key length");
    mac.update(target.method.as_bytes());
    mac.update(b"|");
    mac.update(target.database_id.as_bytes());
    mac.update(b"|");
    mac.update(target.resource.as_bytes());
    mac.update(b"|");
    mac.update(expires_at_ms.to_string().as_bytes());
    mac
}

/// Random 32-byte secret as lowercase hex for durable storage.
pub(crate) fn new_secret_hex() -> String {
    let mut bytes = [0u8; 32];
    if fill_os(&mut bytes).is_err() {
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = ((t >> ((i % 16) * 4)) as u8).wrapping_add(i as u8);
        }
    }
    hex_lower(&bytes)
}

fn fill_os(buf: &mut [u8]) -> Result<(), ()> {
    use std::fs::File;
    use std::io::Read;
    let mut f = File::open("/dev/urandom").map_err(|_| ())?;
    f.read_exact(buf).map_err(|_| ())
}

/// Decode a stored hex secret.
pub(crate) fn secret_from_hex(hex: &str) -> ApiResult<Vec<u8>> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ApiError::invalid(error_fields::PRESIGN_SECRET));
    }
    let mut out = Vec::with_capacity(32);
    for chunk in hex.as_bytes().chunks(2) {
        let hi =
            from_hex(chunk[0]).ok_or_else(|| ApiError::invalid(error_fields::PRESIGN_SECRET))?;
        let lo =
            from_hex(chunk[1]).ok_or_else(|| ApiError::invalid(error_fields::PRESIGN_SECRET))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
