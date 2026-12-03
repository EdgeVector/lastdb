//! Wake signal that ends the sync loop's sleep early.
//!
//! A wake needs no durability: a lost wake waits for the next timed turn, and
//! the loop runs a turn when it starts. So nothing here waits for the drive.
//! - Inside the daemon, [`wake_loop`] sets a flag and wakes the sleeping loop
//!   through a `Notify`. A committed write calls it before its reply, so it
//!   touches no file.
//! - Another process (the `lastdb` command) calls [`request_wake`], which
//!   creates the empty `log-sync/wake` marker. The sleeping loop checks for it
//!   every `WAKE_POLL`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::LazyLock;
use std::time::Duration;

use tokio::sync::Notify;

use crate::profile::private_fs as disk;

const WAKE_FILE: &str = disk_format::layout::LOG_SYNC_WAKE_FILE;
/// How often a sleeping sync turn checks for the marker of another process.
const WAKE_POLL: Duration = Duration::from_millis(50);

/// A wake asked inside this process and not yet taken by a turn.
static WOKEN: AtomicBool = AtomicBool::new(false);
/// Explicit wake asking the sync loop to drop timed retry backoffs immediately.
static RETRY_NOW: AtomicBool = AtomicBool::new(false);
/// Ends the sleep of the loop as soon as [`WOKEN`] is set.
static WAKE: LazyLock<Notify> = LazyLock::new(Notify::new);

/// Ask the sync loop of this daemon to run a turn now. No file, no drive flush.
pub(crate) fn wake_loop() {
    WOKEN.store(true, Ordering::Release);
    WAKE.notify_waiters();
}

/// Ask the sync loop to run now and drop timed retry backoffs (used on explicit user/admin
/// wakes, grant changes, and newly opened/joined databases).
pub(crate) fn wake_retry_now() {
    RETRY_NOW.store(true, Ordering::Release);
    wake_loop();
}

/// Ask the sync loop of the daemon that serves `home` to run a turn, from another process.
/// Creates the empty marker when it is absent; nothing waits for the drive.
pub fn request_wake(home: &Path) {
    let _ = disk::touch_marker(&wake_path(home));
}

pub(super) enum Wake {
    None,
    Work,
    Explicit,
}

/// Take every pending wake. Only explicit wakes may clear error backoff deadlines.
pub(super) fn consume_wake(home: &Path) -> Wake {
    let work = WOKEN.swap(false, Ordering::AcqRel);
    let retry = RETRY_NOW.swap(false, Ordering::AcqRel);
    let marked = std::fs::remove_file(wake_path(home)).is_ok();
    if retry || marked {
        Wake::Explicit
    } else if work {
        Wake::Work
    } else {
        Wake::None
    }
}

fn wake_path(home: &Path) -> PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR).join(WAKE_FILE)
}

fn wake_pending(home: &Path) -> bool {
    WOKEN.load(Ordering::Acquire) || wake_path(home).is_file()
}

/// Sleep up to `limit`, returning early when a wake arrives.
pub(super) async fn pause_unless_wake(home: &Path, limit: Duration) {
    let mut left = limit;
    while left > Duration::ZERO {
        let woken = WAKE.notified();
        tokio::pin!(woken);
        // Registered before the check, so a wake between the check and the wait still ends it.
        woken.as_mut().enable();
        if wake_pending(home) {
            return;
        }
        let step = WAKE_POLL.min(left);
        tokio::select! {
            () = &mut woken => return,
            () = tokio::time::sleep(step) => {}
        }
        left = left.saturating_sub(step);
    }
}
