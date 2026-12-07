//! The slow rule of an upload: replace a connection that is slow from its start.
//!
//! A presigned PUT cannot continue on another connection, so replacing one means sending the blob
//! again from its first byte. That is worth it only when little was sent. So the rule looks at a
//! connection once, at the end of its first [`SLOW_WINDOW`]: when the transport took fewer bytes
//! of the body than the floor allows ([`SLOW_FLOOR_BYTES_PER_SECOND`]) and no answer came, the
//! connection is dropped and the blob goes again on a fresh one. What is lost is under one window
//! of work. A connection that turns slow later is kept: sending again could cost more than it
//! saves, and the stall rule still ends a connection that stops.
//!
//! Why it exists. On LastDB Cloud DEV one of seven concurrent 45 MiB uploads took 293 s on one
//! connection (about 160 KiB/s, never 30 s without a byte) while the six beside it, from the same
//! machine at the same time, took 2 to 9 s (log-sync-proofs run 46335373952). The link was fast;
//! that connection was not.
//!
//! A slow uplink must not pay for this, and uplinks under the floor are common. Three bounds:
//!
//! * An upload replaces at most [`MAX_REPLACEMENTS`] connections.
//! * After a replacement the fresh connection is compared with the one it replaced. If it did not
//!   take at least twice the bytes in its first window, the link is slow, not the connection: the
//!   rule is off for the rest of the upload.
//! * That verdict is kept for [`SLOW_LINK_MEMORY`] for every upload of the process. So a process
//!   on a slow uplink loses one window (5 s) of one upload, or of each upload that is in its
//!   first window at that moment, and then none for ten minutes.
//!
//! The count is of bytes the transport took, which runs ahead of the network by what the kernel
//! holds unsent (a few MiB at most). The floor over one window is 10 MiB, so a connection that
//! trickles is still under it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::{MAX_REPLACEMENTS, SLOW_FLOOR_BYTES_PER_SECOND, SLOW_WINDOW};

/// How long the process keeps the verdict that its uplink is slow.
pub const SLOW_LINK_MEMORY: Duration = Duration::from_secs(600);

/// When the verdict "the uplink is slow" ends, if one is in force.
static SLOW_UPLINK_UNTIL: Mutex<Option<Instant>> = Mutex::new(None);

fn uplink_is_slow() -> bool {
    SLOW_UPLINK_UNTIL
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .is_some_and(|until| Instant::now() < until)
}

fn note_slow_uplink() {
    *SLOW_UPLINK_UNTIL
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now() + SLOW_LINK_MEMORY);
}

/// The slow rule of one upload, over all its connections.
pub(crate) struct SlowStart {
    replaced: u32,
    /// The bytes the connection replaced last took in its first window.
    before: Option<u64>,
    off: bool,
}

impl SlowStart {
    pub(crate) fn new() -> Self {
        Self {
            replaced: 0,
            before: None,
            off: uplink_is_slow(),
        }
    }

    /// Resolves with the reason when the connection that fills `taken` is to be replaced: its
    /// first window ended, it took fewer bytes than the floor, and the bounds allow it. Never
    /// resolves otherwise, so it can stand beside the upload in a `select!`.
    pub(crate) async fn replace_after_first_window(&mut self, taken: &AtomicU64) -> String {
        if !self.off {
            tokio::time::sleep(SLOW_WINDOW).await;
            if let Some(why) = self.judge(taken.load(Ordering::Relaxed)) {
                return why;
            }
        }
        std::future::pending().await
    }

    fn judge(&mut self, got: u64) -> Option<String> {
        let seconds = SLOW_WINDOW.as_secs();
        if self.off || got >= SLOW_FLOOR_BYTES_PER_SECOND * seconds {
            return None;
        }
        if let Some(before) = self.before {
            if got < before.saturating_mul(2).max(1) {
                // A fresh connection was no faster: the link is slow, not the connection.
                self.off = true;
                note_slow_uplink();
                return None;
            }
        }
        if self.replaced >= MAX_REPLACEMENTS {
            self.off = true;
            return None;
        }
        self.replaced += 1;
        self.before = Some(got);
        Some(format!(
            "{got} bytes taken and no answer in the first {seconds} s, under the floor of {SLOW_FLOOR_BYTES_PER_SECOND} bytes a second"
        ))
    }
}
