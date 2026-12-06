//! Encrypted mailbox upload. Contract only.
//!
//! `POST /mailbox/v1/upload` returns one presigned R2 PUT for an authenticated
//! account that is currently paid. The URL lasts 5 minutes and is bound to the
//! declared size and SHA-256. Public reads are not this API. They are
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
    pub sha256: String,
    /// Optional standard base64 MD5 of the object bytes (16 raw bytes). When present, the presigned PUT is also bound to `Content-MD5`. Absent requests stay bound to `content-length` and SHA-256.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_md5: Option<String>,
}

/// Presigned PUT for exactly one object key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxUploadResponse {
    /// R2 PUT URL. Valid for [`PRESIGN_TTL_SECONDS`] and bound to `size` and `sha256`.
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

/// Reject a malformed address, checksum, or size. The string is the field name.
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

/// Standard base64 of 16 bytes: 24 characters, padded with `==`.
fn is_content_md5(value: &str) -> bool {
    if value.len() != 24 || !value.ends_with("==") {
        return false;
    }
    let mut acc = 0u32;
    let mut bits = 0u32;
    let mut count = 0usize;
    for byte in value.bytes() {
        if byte == b'=' {
            break;
        }
        let Some(digit) = base64_digit(byte) else {
            return false;
        };
        acc = acc.wrapping_shl(6) | u32::from(digit);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            count += 1;
        }
    }
    count == 16
}

fn base64_digit(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn is_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}
