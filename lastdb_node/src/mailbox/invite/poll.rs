//! Poll cadence from Addendum A. The owner waits 60 seconds.
//! The joiner starts at 5 seconds and backs off to 60.

/// Owner interval, in seconds, after the check at startup.
pub const OWNER_POLL_SECS: u64 = 60;

/// Joiner wait before attempt `step`, starting at 5 seconds and capping at 60.
#[must_use]
pub fn joiner_wait_secs(step: u32) -> u64 {
    let shift = step.min(4);
    5u64.saturating_mul(1u64 << shift).min(OWNER_POLL_SECS)
}
