//! Protocol caps, bounds, and object-store checksum header helpers.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

pub use mutation_log::{BUNDLE_BLOB_SIZE_MAX, BUNDLE_CHANGE_COUNT_MAX};

use crate::{decode_hex32, error_fields, Refusal};

/// The protocol version a 426 `upgrade_required` answer names as the minimum.
pub const MINIMUM_PROTOCOL_VERSION: u32 = 3;

/// Maximum clock skew accepted on `X-LastDB-Issued-At`, in seconds.
pub const SKEW_SECS: u64 = 60;

/// Maximum future clock skew accepted on a member `data` entry's `lamport` order value, in
/// milliseconds (5 minutes).
pub const MAX_MEMBER_FUTURE_SKEW_MS: u64 = 300_000;

/// Minimum retention window for seen request nonces (`2 * SKEW_SECS`), in seconds.
pub const NONCE_RETENTION_SECS: u64 = SKEW_SECS * 2;

/// Maximum entries in one `log.append` batch or one `log.read` page.
pub const MAX_BATCH: usize = 90;

/// [`MAX_BATCH`] as `u32`, for `LogReadRequest::limit` and spool paging.
pub const MAX_BATCH_U32: u32 = 90;

/// Maximum committed blobs returned by one `blob.list` page.
pub const LIST_PAGE: usize = 1_000;

/// Platform payload cap for any relay JSON request or response body (6 MiB).
pub const PLATFORM_PAYLOAD_MAX_BYTES: usize = 6 * 1024 * 1024;

/// Maximum uncompressed byte budget for one outgoing log-segment batch (2 MiB).
pub const BATCH_BYTES: u64 = 2 * 1024 * 1024;

/// Maximum byte length of a `log.read` cursor token.
pub const CURSOR_MAX_LEN: usize = 256;

/// Maximum byte length of a single log segment blob accepted on read (16 MiB).
pub const MAX_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;

/// The most stream heads one `blob.drop` may name, the snapshot stream not counted.
pub const MAX_DROP_HEADS: usize = 1024;

/// The most digests one `blob.drop` may name.
pub const MAX_DROP_DIGESTS: usize = 25;

/// The most databases one `log.changed` names.
pub const MAX_CHANGED_DATABASES: usize = 64;

/// Maximum number of relay-supplied headers on a presigned upload or download.
pub const MAX_PRESIGNED_HEADERS: usize = 32;

/// Maximum byte length of one presigned header name.
pub const MAX_HEADER_NAME_BYTES: usize = 128;

/// Maximum byte length of one presigned header value.
pub const MAX_HEADER_VALUE_BYTES: usize = 1024;

/// Presigned upload header enforcing the SHA-256 digest of the uploaded object.
pub const CHECKSUM_SHA256_HEADER: &str = "x-amz-checksum-sha256";

/// Supported snapshot manifest format version.
pub const MANIFEST_VERSION: u32 = 1;

/// Maximum byte length of a snapshot manifest blob read into memory (16 MiB).
pub const MANIFEST_LIMIT: u64 = 16 * 1024 * 1024;

/// Maximum number of files listed by one snapshot manifest.
pub const MAX_MANIFEST_FILES: usize = 4096;

/// Compute the `x-amz-checksum-sha256` header value (standard padded base64 of the 32 digest
/// bytes) for a 64-character lowercase hex SHA-256 digest. Returns `None` if `sha256_hex` is not
/// 64 lowercase hex characters.
#[must_use]
pub fn checksum_sha256_header(sha256_hex: &str) -> Option<String> {
    let raw = decode_hex32(sha256_hex)?;
    Some(STANDARD.encode(raw))
}

/// Refuse a `bundle` entry of a `log.append` whose `blob_size` or `change_count` is zero or above
/// its cap ([`BUNDLE_BLOB_SIZE_MAX`], [`BUNDLE_CHANGE_COUNT_MAX`], the caps every node applies to
/// a bundle it accepts). Every relay asks this for each entry of a protocol 3 `log.append`, and
/// the protocol 3 document carries the same caps as the schema bounds of the two members. Any
/// other kind passes.
///
/// # Errors
///
/// 400 `invalid_request` naming `entries.blob_size` or `entries.change_count`.
pub fn check_bundle_caps(entry: &mutation_log::SignedEntry) -> Result<(), Refusal> {
    let mutation_log::SignedEntry::Bundle { body, .. } = entry else {
        return Ok(());
    };
    if body.blob_size == 0 || body.blob_size > BUNDLE_BLOB_SIZE_MAX {
        return Err(Refusal::invalid(error_fields::ENTRIES_BLOB_SIZE));
    }
    if body.change_count == 0 || body.change_count > BUNDLE_CHANGE_COUNT_MAX {
        return Err(Refusal::invalid(error_fields::ENTRIES_CHANGE_COUNT));
    }
    Ok(())
}
