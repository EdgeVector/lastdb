//! Encrypted mailbox upload. Contract only.
//!
//! `POST /mailbox/v1/upload` returns one presigned R2 PUT for an authenticated
//! account that is currently paid. The URL lasts 5 minutes and is bound to the
//! declared size and SHA-256. When the request includes [`MailboxUploadRequest::content_md5`],
//! the server also signs that value as the [`CONTENT_MD5_HEADER`], so R2 rejects a
//! mismatched body with HTTP 400 `BadDigest`. SHA-256 stays the content address and
//! the end-to-end check. Public reads are not this API. They are
//! `GET https://mailbox.dev.lastdb.com/m/{address}` and
//! `GET https://mailbox.lastdb.com/m/{address}` (DEV and PROD), and `/d/{address}`
//! on the same hosts. Bulletin routes stay in [`crate::bulletin`].

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Paid upload of one mailbox or deliver object.
pub const MAILBOX_UPLOAD_PATH: &str = "/mailbox/v1/upload";
/// Presigned PUT lifetime, in seconds.
pub const PRESIGN_TTL_SECONDS: u64 = 300;
/// Mailbox object cap. Same number as `encrypted_mailbox::MAX_MAILBOX_OBJECT_BYTES`.
pub const MAX_MAILBOX_UPLOAD_BYTES: u64 = 64 * 1024;
/// Cap for a deliver object. Same number as `encrypted_mailbox::MAX_DELIVER_OBJECT_BYTES`.
pub const MAX_DELIVER_UPLOAD_BYTES: u64 = 10 * 1024 * 1024;
/// Existing storage-quota field on HTTP 429 [`RATE_LIMITED_CODE`].
pub const QUOTA_BYTES_FIELD: &str = "quota.bytes";
/// HTTP 429 error code shared with the existing quota refusal.
pub const RATE_LIMITED_CODE: &str = "rate_limited";
/// DEV public read host.
pub const MAILBOX_DEV_HOST: &str = "mailbox.dev.lastdb.com";
/// PROD public read host.
pub const MAILBOX_PROD_HOST: &str = "mailbox.lastdb.com";
/// Public GET of one mailbox object on DEV. `{address}` is 64 lowercase hex characters.
pub const MAILBOX_DEV_READ_URL: &str = "https://mailbox.dev.lastdb.com/m/{address}";
/// Public GET of one mailbox object on PROD. `{address}` is 64 lowercase hex characters.
pub const MAILBOX_PROD_READ_URL: &str = "https://mailbox.lastdb.com/m/{address}";
/// Public GET of one deliver object on DEV. `{address}` is 64 lowercase hex characters.
pub const DELIVER_DEV_READ_URL: &str = "https://mailbox.dev.lastdb.com/d/{address}";
/// Public GET of one deliver object on PROD. `{address}` is 64 lowercase hex characters.
pub const DELIVER_PROD_READ_URL: &str = "https://mailbox.lastdb.com/d/{address}";

/// Which object the presigned PUT may write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum MailboxUploadKind {
    /// Key `m/<address>`, at most 64 KiB.
    Mailbox,
    /// Key `d/<address>`, at most 10 MiB.
    #[serde(rename = "deliver")]
    DeliverObject,
}

/// `POST /mailbox/v1/upload` body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxUploadRequest {
    /// Mailbox (`m/`) or deliver (`d/`).
    pub kind: MailboxUploadKind,
    /// 64 lowercase hex characters. SHA-256 address from the mailbox contract.
    pub address: String,
    /// Exact object size, in bytes. The PUT is bound to this length.
    pub size: u64,
    /// 64 lowercase hex characters. SHA-256 of the object bytes. The PUT is bound to it.
    /// SHA-256 stays the content address and the end-to-end check.
    pub sha256: String,
    /// Standard padded base64 of the 16-byte MD5 of the object bytes, the S3
    /// `Content-MD5` header value. Absent on existing clients.
    ///
    /// When present, the server signs this value as [`CONTENT_MD5_HEADER`] on the
    /// presigned PUT, so R2 rejects a mismatched body with HTTP 400 `BadDigest`.
    /// The client computes the digest. This crate does not hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_md5: Option<String>,
}

/// Presigned PUT for exactly one object key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxUploadResponse {
    /// R2 PUT URL. Valid for [`PRESIGN_TTL_SECONDS`] and bound to `size` and `sha256`.
    /// When the request included `content_md5`, the URL is also signed over
    /// [`CONTENT_MD5_HEADER`], and the client sends that header with the same value.
    pub url: String,
    /// Seconds until the URL expires. Always [`PRESIGN_TTL_SECONDS`].
    pub expires_in_seconds: u64,
    /// Object key: `m/<address>` or `d/<address>`.
    pub key: String,
}

/// Size cap for `kind`.
#[must_use]
pub const fn upload_cap(kind: MailboxUploadKind) -> u64 {
    match kind {
        MailboxUploadKind::Mailbox => MAX_MAILBOX_UPLOAD_BYTES,
        MailboxUploadKind::DeliverObject => MAX_DELIVER_UPLOAD_BYTES,
    }
}

/// Reject a malformed address, checksum, size, or Content-MD5. The string is the field name.
///
/// `content_md5` may be absent. When present it must be the canonical [`CONTENT_MD5_HEADER`]
/// value: standard padded base64 of exactly 16 bytes.
pub fn check_upload(request: &MailboxUploadRequest) -> Result<(), &'static str> {
    if !is_hex64(&request.address) {
        return Err("address");
    }
    if !is_hex64(&request.sha256) {
        return Err("sha256");
    }
    if request.size == 0 || request.size > upload_cap(request.kind) {
        return Err("size");
    }
    if request
        .content_md5
        .as_deref()
        .is_some_and(|value| !is_content_md5(value))
    {
        return Err("content_md5");
    }
    Ok(())
}

/// S3 header signed into the presigned PUT when [`MailboxUploadRequest::content_md5`] is present.
pub const CONTENT_MD5_HEADER: &str = "Content-MD5";

/// Standard base64 alphabet used by the S3 `Content-MD5` header (RFC 4648, with padding).
const CONTENT_MD5_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Format a 16-byte MD5 digest as the [`CONTENT_MD5_HEADER`] value.
///
/// The caller computes the digest. This function only applies standard padded base64,
/// which is what S3 and R2 expect on `Content-MD5`.
#[must_use]
pub fn content_md5_value(digest: &[u8; 16]) -> String {
    let mut out = String::with_capacity(24);
    for chunk in digest[..15].chunks_exact(3) {
        push_content_md5_triple(&mut out, chunk[0], chunk[1], chunk[2]);
    }
    push_content_md5_tail(&mut out, digest[15]);
    out
}

/// True when `value` is the canonical [`CONTENT_MD5_HEADER`] spelling of a 16-byte digest.
#[must_use]
pub fn is_content_md5(value: &str) -> bool {
    decode_content_md5(value).is_some()
}

fn is_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn push_content_md5_triple(out: &mut String, a: u8, b: u8, c: u8) {
    push_content_md5_digit(out, a >> 2);
    push_content_md5_digit(out, ((a & 0x03) << 4) | (b >> 4));
    push_content_md5_digit(out, ((b & 0x0f) << 2) | (c >> 6));
    push_content_md5_digit(out, c & 0x3f);
}

fn push_content_md5_tail(out: &mut String, byte: u8) {
    push_content_md5_digit(out, byte >> 2);
    push_content_md5_digit(out, (byte & 0x03) << 4);
    out.push('=');
    out.push('=');
}

fn push_content_md5_digit(out: &mut String, sextet: u8) {
    out.push(char::from(CONTENT_MD5_ALPHABET[usize::from(sextet)]));
}

fn decode_content_md5(value: &str) -> Option<[u8; 16]> {
    let bytes = value.as_bytes();
    if bytes.len() != 24 || bytes[22] != b'=' || bytes[23] != b'=' {
        return None;
    }
    let mut out = [0u8; 16];
    for group in 0..5 {
        let index = group * 4;
        let [a, b, c] = decode_content_md5_quartet(
            bytes[index],
            bytes[index + 1],
            bytes[index + 2],
            bytes[index + 3],
        )?;
        let at = group * 3;
        out[at] = a;
        out[at + 1] = b;
        out[at + 2] = c;
    }
    let high = content_md5_sextet(bytes[20])?;
    let low = content_md5_sextet(bytes[21])?;
    if (low & 0x0f) != 0 {
        return None;
    }
    out[15] = (high << 2) | (low >> 4);
    Some(out)
}

fn decode_content_md5_quartet(w: u8, x: u8, y: u8, z: u8) -> Option<[u8; 3]> {
    let a = content_md5_sextet(w)?;
    let b = content_md5_sextet(x)?;
    let c = content_md5_sextet(y)?;
    let d = content_md5_sextet(z)?;
    Some([
        (a << 2) | (b >> 4),
        ((b & 0x0f) << 4) | (c >> 2),
        ((c & 0x03) << 6) | d,
    ])
}

fn content_md5_sextet(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}
