//! When a routine snapshot is due. This is the one place the numbers are set.
//!
//! A device that joins, or one that was away for long, reads every entry after the newest
//! snapshot, so their number sets how long it waits. A snapshot costs the hash of every file and
//! the upload of the changed ones. That is little for a small database, which therefore takes
//! them more often.

use super::snapshot_entry::{entries_since, snapshot_head};
use super::snapshot_known as known;
use super::snapshot_state::load_last;
use super::Ctx;
use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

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

/// `streams` is what the relay listed in this turn.
pub(super) async fn auto_due(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<bool, String> {
    let last = load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| known::same_relay(ctx, &client.base, last.relay.as_deref()));
    let (through, seq) = last
        .as_ref()
        .map_or((&[][..], 0), |last| (last.through.as_slice(), last.seq));
    let entries = entries_since(ctx, through, seq).await?;
    if entries >= ENTRIES {
        return Ok(true);
    }
    if entries < SMALL_ENTRIES || last.is_none() || !small_and_rested(ctx) {
        return Ok(false);
    }
    // Another device of the owner can have taken a newer snapshot than this one knows.
    let Some((head, newest)) = snapshot_head(ctx, client, streams).await? else {
        return Ok(false);
    };
    Ok(rested(head.time) && entries_since(ctx, &newest.through, 0).await? >= SMALL_ENTRIES)
}

/// True when the last snapshot of this device was small and is old enough for the next one.
fn small_and_rested(ctx: &Ctx<'_>) -> bool {
    known::known(&ctx.host.home, &ctx.database_id).is_some_and(|last| {
        last.bytes.is_some_and(|bytes| bytes <= SMALL_BYTES) && last.taken_at_ms.is_some_and(rested)
    })
}

/// True when a snapshot of the time `at` is old enough for the next one of a small database.
pub(super) fn rested(at: u64) -> bool {
    now_ms().saturating_sub(at) >= SMALL_PAUSE_MS
}
