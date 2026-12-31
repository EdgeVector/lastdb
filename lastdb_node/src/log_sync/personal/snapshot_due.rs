//! When a routine snapshot is due. This is the one place the numbers are set.
//!
//! A device that joins, or one that was away for long, reads every entry after the newest
//! snapshot, so their number sets how long it waits. A snapshot costs the hash of every file and
//! the upload of the changed ones. That is little for a small database, which therefore takes
//! them more often.

use crate::log_sync::chain_grant::now_ms;

/// A snapshot of any database is due once this many entries have been applied across all
/// streams of it since its last snapshot.
pub(super) const ENTRIES: u64 = 25_000;

/// The same for a small database, whose last snapshot held at most [`SMALL_BYTES`].
pub(super) const SMALL_ENTRIES: u64 = 1_000;
pub(super) const SMALL_BYTES: u64 = 16 << 20;
/// The shortest time between two snapshots by [`SMALL_ENTRIES`]. The relay keeps the entries after
/// the older of the two newest snapshots. In a burst of writes, a device that reads along more
/// slowly must not find them gone.
pub(super) const SMALL_PAUSE_MS: u64 = 60 * 60 * 1000;

/// True when a snapshot of the time `at` is old enough for the next one of a small database.
pub(super) fn rested(at: u64) -> bool {
    now_ms().saturating_sub(at) >= SMALL_PAUSE_MS
}
