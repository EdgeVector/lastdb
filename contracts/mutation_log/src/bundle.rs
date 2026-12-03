//! Signed bundle entries: the caps of a bundle body.

use crate::accept::RejectReason;
use crate::entry::BundleBody;

/// Max encrypted bundle blob size (64 MiB).
pub const BUNDLE_BLOB_SIZE_MAX: u64 = 67_108_864;

/// Max inner data changes per bundle.
pub const BUNDLE_CHANGE_COUNT_MAX: u32 = 10_000;

/// Validate bundle body caps and `change_count` minimum (OpenAPI).
pub fn validate_bundle_body(body: &BundleBody) -> Option<RejectReason> {
    if body.blob_size == 0
        || body.blob_size > BUNDLE_BLOB_SIZE_MAX
        || body.change_count == 0
        || body.change_count > BUNDLE_CHANGE_COUNT_MAX
    {
        return Some(RejectReason::Malformed("bundle over cap or invalid counts"));
    }
    None
}
