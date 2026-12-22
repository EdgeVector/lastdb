//! Encrypted mailbox upload.
//!
//! `POST /mailbox/v5/upload` returns one presigned HTTPS PUT for an
//! authenticated account that is currently paid. The URL lasts 5 minutes and
//! is bound to the declared size and SHA-256. Mailbox objects (`m/<address>`)
//! are write-once: any upload or invite-upload to an `m/<address>` that
//! already exists is refused with [`crate::error::CloudErrorCode::AlreadyExists`] (and
//! presigned `m/` PUTs enforce `If-None-Match: *`). Live deliver objects
//! (`d/<address>`) are bound to their creating account; same-account uploads
//! overwrite the object, while a cross-account overwrite is refused with
//! [`crate::error::CloudErrorCode::Forbidden`] and field [`CROSS_ACCOUNT_FIELD`]. Every voucher is bound to its registered `m/<address>`.
//!
//! Retention: an object stays readable for [`MAILBOX_RETENTION_SECS`] (`m/`) or
//! [`DELIVER_RETENTION_SECS`] (`d/`) after its upload is signed; a same-account `d/` overwrite
//! starts the period again. Then LastDB Cloud deletes it and returns its bytes to the quota.
//!
//! A store write that loses a race with another request is 503 `unavailable`, retryable after
//! `retry_after_ms`. A request object is closed; a reply object is open.
//!
//! Public reads are not this API. They use `GET /m/{address}` and
//! `GET /d/{address}` on the environment's `mailbox_origin`
//! (`lastdb_node/environments.json` and runtime DEV configuration).

use mailbox_limits::{MAX_DELIVER_OBJECT_BYTES, MAX_MAILBOX_OBJECT_BYTES};
#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Paid upload of one mailbox or deliver object.
pub const MAILBOX_UPLOAD_PATH: &str = mailbox_path!("/upload");
/// Paid registration of one invite voucher. LastDB Cloud stores the hash only.
pub const MAILBOX_VOUCHER_PATH: &str = mailbox_path!("/voucher");
/// One invite-request upload. The voucher replaces account authentication.
pub const MAILBOX_INVITE_UPLOAD_PATH: &str = mailbox_path!("/invite-upload");
/// How long a mailbox object (`m/<address>`) is kept after its upload is signed, in seconds.
pub const MAILBOX_RETENTION_SECS: u64 = 2 * 24 * 60 * 60;
/// How long a deliver object (`d/<address>`) is kept after its latest upload is signed, in
/// seconds.
pub const DELIVER_RETENTION_SECS: u64 = 8 * 24 * 60 * 60;
/// Presigned PUT lifetime, in seconds.
pub const PRESIGN_TTL_SECONDS: u64 = 300;
/// Mailbox object cap shared with the encrypted mailbox contract.
pub const MAX_MAILBOX_UPLOAD_BYTES: u64 = MAX_MAILBOX_OBJECT_BYTES as u64;
/// Invite voucher lifetime cap, in milliseconds. Same 24-hour invite end.
pub const MAX_VOUCHER_LIFETIME_MS: u64 = 24 * 60 * 60 * 1000;
/// Clock-skew leeway above [`MAX_VOUCHER_LIFETIME_MS`] accepted during voucher registration.
pub const VOUCHER_CLOCK_SKEW_MS: u64 = 5 * 60 * 1000;
/// Cap for a deliver object, in bytes.
pub const MAX_DELIVER_UPLOAD_BYTES: u64 = MAX_DELIVER_OBJECT_BYTES as u64;
/// `field` of a refusal of a spent storage quota: [`crate::error::CloudErrorCode::QuotaExceeded`]
/// (HTTP 403), or, from a service older than that code, [`crate::error::CloudErrorCode::RateLimited`]
/// (HTTP 429, `retryable` false). Read both with [`crate::error::CloudApiError::is_quota_exceeded`].
pub const QUOTA_BYTES_FIELD: &str = "quota.bytes";
/// Validation field returned when `size` exceeds the object kind's cap (HTTP 413).
pub const SIZE_EXCEEDED_FIELD: &str = "size.max";
/// `field` of a [`crate::error::CloudErrorCode::Forbidden`] refusal of a deliver upload when the
/// live `d/<address>` belongs to another account.
pub const CROSS_ACCOUNT_FIELD: &str = "address";
/// `field` of a [`crate::error::CloudErrorCode::PaidAccountRequired`] refusal.
pub const PAYMENT_SUBSCRIPTION_FIELD: &str = "payment.subscription";

/// Which object the presigned PUT may write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum MailboxUploadKind {
    /// Key `m/<address>`, write-once, at most 64 KiB.
    Mailbox,
    /// Key `d/<address>`, owner-bound while live, at most 10 MiB.
    #[serde(rename = "deliver")]
    DeliverObject,
}

/// `POST /mailbox/v5/upload` body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxUploadRequest {
    /// Mailbox (`m/`) or deliver (`d/`).
    pub kind: MailboxUploadKind,
    /// 64 lowercase hex characters, non-zero. Opaque 32-byte object address (or a `lastdb-deliver-v3` address).
    pub address: String,
    /// Exact object size, in bytes. The PUT is bound to this length.
    pub size: u64,
    /// 64 lowercase hex characters, non-zero. SHA-256 of the object bytes. The PUT is bound to it.
    pub sha256: String,
}

/// Presigned PUT for exactly one object key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct MailboxUploadResponse {
    /// Presigned HTTPS PUT URL. Valid for [`PRESIGN_TTL_SECONDS`] and bound to `size` and `sha256`
    /// (plus `If-None-Match: *` for write-once `m/<address>`).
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

/// Reject a malformed address, checksum, or size.
///
/// Returns the failing field name (HTTP 400), or [`SIZE_EXCEEDED_FIELD`] when
/// `size` exceeds the kind cap (HTTP 413).
pub fn check_upload(request: &MailboxUploadRequest) -> Result<(), &'static str> {
    if !is_nonzero_hex64(&request.address) {
        return Err("address");
    }
    if !is_nonzero_hex64(&request.sha256) {
        return Err("sha256");
    }
    if request.size == 0 {
        return Err("size");
    }
    if request.size > upload_cap(request.kind) {
        return Err(SIZE_EXCEEDED_FIELD);
    }
    Ok(())
}

/// `POST /mailbox/v5/voucher` body. The paid owner registers a hash bound exclusively
/// to one invite request address (`m/<address>`), not the raw voucher.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxVoucherRequest {
    /// 64 lowercase hex characters, non-zero. SHA-256 from `encrypted_mailbox::voucher_hash`.
    pub voucher_hash: String,
    /// 64 lowercase hex characters, non-zero. Fixed invite request address (`m/<address>`)
    /// this voucher is bound to.
    pub address: String,
    /// Exclusive end, milliseconds since the epoch. At most 24 hours after the caller's now.
    pub ends_at_ms: u64,
}

/// Confirmation that LastDB Cloud stored the voucher hash and its bound address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct MailboxVoucherResponse {
    /// The hash that was stored.
    pub voucher_hash: String,
    /// The bound invite request address (`m/<address>`).
    pub address: String,
    /// The end time that was stored.
    pub ends_at_ms: u64,
}

/// `POST /mailbox/v5/invite-upload` body. No account. One use of the voucher,
/// valid only for the `m/<address>` registered with that voucher.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MailboxInviteUploadRequest {
    /// 64 lowercase hex characters, non-zero. The raw 32-byte voucher.
    pub voucher: String,
    /// 64 lowercase hex characters, non-zero. The invite request address, written once at `m/<address>`.
    pub address: String,
    /// Exact object size, in bytes. At most [`MAX_MAILBOX_UPLOAD_BYTES`].
    pub size: u64,
    /// 64 lowercase hex characters, non-zero. SHA-256 of the object bytes.
    pub sha256: String,
}

/// Reject a voucher registration whose hash, bound address, or end is malformed.
///
/// `now_ms` is the caller's clock (must be non-zero). The end must fall within
/// 24 hours (plus [`VOUCHER_CLOCK_SKEW_MS`] clock-skew margin) after it.
pub fn check_voucher(request: &MailboxVoucherRequest, now_ms: u64) -> Result<(), &'static str> {
    if !is_nonzero_hex64(&request.voucher_hash) {
        return Err("voucher_hash");
    }
    if !is_nonzero_hex64(&request.address) {
        return Err("address");
    }
    if now_ms == 0 {
        return Err("ends_at_ms");
    }
    let Some(life) = request.ends_at_ms.checked_sub(now_ms) else {
        return Err("ends_at_ms");
    };
    if life == 0 || life > MAX_VOUCHER_LIFETIME_MS + VOUCHER_CLOCK_SKEW_MS {
        return Err("ends_at_ms");
    }
    Ok(())
}

/// Reject a malformed invite upload. The cap is 64 KiB. The voucher is spent once.
///
/// Returns the failing field name (HTTP 400), or [`SIZE_EXCEEDED_FIELD`] when
/// `size` exceeds [`MAX_MAILBOX_UPLOAD_BYTES`] (HTTP 413).
pub fn check_invite_upload(request: &MailboxInviteUploadRequest) -> Result<(), &'static str> {
    if !is_nonzero_hex64(&request.voucher) {
        return Err("voucher");
    }
    if !is_nonzero_hex64(&request.address) {
        return Err("address");
    }
    if !is_nonzero_hex64(&request.sha256) {
        return Err("sha256");
    }
    if request.size == 0 {
        return Err("size");
    }
    if request.size > MAX_MAILBOX_UPLOAD_BYTES {
        return Err(SIZE_EXCEEDED_FIELD);
    }
    Ok(())
}

fn is_nonzero_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        && value.bytes().any(|byte| byte != b'0')
}
