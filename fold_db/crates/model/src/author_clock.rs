//! Monotonic per-device author clock and signed-log ordering bound.

/// Exclusive upper bound on signed-log `ordering_ms` (`2100-01-01T00:00:00Z`),
/// matching `mutation_log::LAMPORT_LIMIT`.
pub const MAX_ORDERING_MS: u64 = disk_format::versions::MAX_ORDERING_MS;

pub use disk_format::dto_store::AuthorClockRow as MutationAuthorClockState;

#[must_use]
pub fn mutation_author_clock_key(device_id: &str) -> String {
    format!(
        "{}{}",
        disk_format::kv::AUTHOR_CLOCK_PREFIX,
        crate::keys::canonical::hex::sha256_hex(device_id)
    )
}
