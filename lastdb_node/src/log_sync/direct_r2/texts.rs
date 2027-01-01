//! Failures that a sync report tells apart. They cross the driver as text.

pub(in crate::log_sync) const READ_FAILED: &str = "direct R2 read failed; not a genuine miss";
pub(in crate::log_sync) const BODY_FAILED: &str = "direct R2 body read failed; not a genuine miss";
pub(in crate::log_sync) const NO_ADMISSION: &str = "direct R2 admission unavailable";
pub(in crate::log_sync) const NO_REPLY: &str = "cannot read direct R2 admission reply";
pub(in crate::log_sync) const RELAY_REQUEST: &str = "relay request failed";
pub(in crate::log_sync) const RELAY_BODY: &str = "relay response body";

/// The cloud gave no answer.
#[cfg(feature = "embedded")]
pub(in crate::log_sync) const UNREACHABLE: [&str; 6] = [
    READ_FAILED,
    BODY_FAILED,
    NO_ADMISSION,
    NO_REPLY,
    RELAY_REQUEST,
    RELAY_BODY,
];

pub(in crate::log_sync) const READ_DENIED: &str = "direct R2 read denied; not a genuine miss";
pub(in crate::log_sync) const NO_GRANT: &str =
    "waiting for a grant: this node may not read the database";
pub(in crate::log_sync) const NO_LONGER_MEMBER: &str =
    "no longer a member: this node may not read the database";
pub(in crate::log_sync) const NO_LOCATOR: &str = "direct R2 share link is missing an owner locator";
