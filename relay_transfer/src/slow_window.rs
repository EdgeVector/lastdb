//! The slow rule of a download: the floor, the window, and the bounds that keep a slow link from
//! paying for it.

use std::time::Duration;

/// A connection that delivers fewer bytes than this floor over one [`SLOW_WINDOW`] is replaced.
///
/// Why 2 MiB a second over 5 seconds. The object store normally serves a connection at tens of
/// MiB a second, and one that trickles keeps trickling (deploy run 46325726752: 300 MiB took 44 s
/// where 3 s is usual, with no stall and no error, so nothing was retried). 2 MiB/s is 16 Mbit/s:
/// under the speed of an ordinary broadband link, so a healthy connection on such a link is never
/// judged slow, and still above the 1.25 MiB/s each of four connections needs to move 300 MiB in
/// 60 s. Five seconds is long enough to cover a handshake, TCP slow start and a short pause of
/// the store, and short enough that a replaced connection costs a few seconds, not the transfer.
///
/// A link that is itself slower than the floor must not pay for this, so the rule is bounded
/// twice. A download replaces at most [`MAX_REPLACEMENTS`] connections. And after a replacement
/// the new connection is compared with the old one: if it did not at least double the bytes of a
/// window, the link is slow, not the connection, and the rule is off for the rest of the
/// download. Only the stall rule applies then, as before. So a slow link pays one extra
/// connection for a file that takes longer than a window, and loses no byte it received.
pub const SLOW_FLOOR_BYTES_PER_SECOND: u64 = 2 * 1024 * 1024;
/// The time over which a connection is measured against the floor.
pub const SLOW_WINDOW: Duration = Duration::from_secs(5);
/// The most connections one download replaces for being slow.
pub const MAX_REPLACEMENTS: u32 = 2;

/// The slow rule of one download (see [`SLOW_FLOOR_BYTES_PER_SECOND`]).
pub(crate) struct SlowRule {
    replaced: u32,
    /// The bytes the connection replaced last delivered in its last window.
    before: Option<u64>,
    off: bool,
}

/// The current window of one connection.
pub(crate) struct Window {
    pub(crate) ends: tokio::time::Instant,
    pub(crate) bytes: u64,
}

impl Window {
    pub(crate) fn open() -> Self {
        Self {
            ends: tokio::time::Instant::now() + SLOW_WINDOW,
            bytes: 0,
        }
    }
}

impl SlowRule {
    pub(crate) fn new() -> Self {
        Self {
            replaced: 0,
            before: None,
            off: false,
        }
    }

    /// Called when a window of a connection ends before the download does. Returns why the
    /// connection is replaced, or `None` to keep it, and opens the next window.
    pub(crate) fn judge(&mut self, window: &mut Window) -> Option<String> {
        let got = std::mem::take(&mut window.bytes);
        window.ends += SLOW_WINDOW;
        let seconds = SLOW_WINDOW.as_secs();
        if self.off || got >= SLOW_FLOOR_BYTES_PER_SECOND * seconds {
            return None;
        }
        if let Some(before) = self.before {
            if got < before.saturating_mul(2).max(1) {
                // A fresh connection was no faster: the link is slow, not the connection.
                self.off = true;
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
            "{got} bytes in {seconds} s, under the floor of {SLOW_FLOOR_BYTES_PER_SECOND} bytes a second"
        ))
    }
}
