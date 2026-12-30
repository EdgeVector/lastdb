//! Wake signal that ends the sync loop's sleep early.
//!
//! A wake needs no durability: a lost wake waits for the next timed turn, and
//! the loop runs a turn when it starts. So nothing here waits for the drive.
//! - Inside the daemon, [`wake_loop`] queues the database and wakes the sleeping loop
//!   through a `Notify`. A read signals that the scheduler should reconsider its deadline.
//!   Neither needs to touch a file.
//! - Another process (the `lastdb` command) calls [`request_wake`], which
//!   creates the empty `log-sync/wake` marker. The sleeping loop checks for it
//!   every `WAKE_POLL`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::profile::private_fs as disk;

const WAKE_FILE: &str = disk_format::layout::LOG_SYNC_WAKE_FILE;
/// How often a sleeping sync turn checks for the marker of another process.
const WAKE_POLL: Duration = Duration::from_millis(50);

const READ: u8 = 1;
const WORK: u8 = 2;
const EXPLICIT: u8 = 4;
static PENDING: AtomicU8 = AtomicU8::new(0);
static DATABASES: LazyLock<Mutex<DatabaseWakes>> = LazyLock::new(Mutex::default);
static WAKE: LazyLock<Notify> = LazyLock::new(Notify::new);

#[derive(Default)]
struct DatabaseWakes {
    work: HashSet<String>,
    reset: HashSet<String>,
    look: HashSet<String>,
}

fn signal(reason: u8) {
    if PENDING.fetch_or(reason, Ordering::AcqRel) & reason == 0 {
        WAKE.notify_waiters();
    }
}

/// Ask the sync loop to run this database's pending work. No file, no drive flush.
pub(crate) fn wake_loop(database_id: &str) {
    DATABASES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .work
        .insert(database_id.to_owned());
    signal(WORK);
}

/// Ask the sync loop to look for news of this database soon: an app is watching it. Direct Sync
/// spaces these looks out. The relay loop paces itself by [`wake_for_read`] instead.
pub(crate) fn wake_for_refresh(database_id: &str) {
    DATABASES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .look
        .insert(database_id.to_owned());
    signal(WORK);
}

pub(crate) fn wake_for_read() {
    signal(READ);
}

/// Ask the sync loop to run now and drop every timed retry backoff for an explicit user/admin
/// wake or a newly opened/joined database.
pub(crate) fn wake_retry_now() {
    signal(EXPLICIT);
}

/// Ask the sync loop to run this database now and drop only its retry backoff.
pub(crate) fn wake_retry_database(database_id: &str) {
    DATABASES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .reset
        .insert(database_id.to_owned());
    signal(WORK);
}

/// Ask the sync loop of the daemon that serves `home` to run a turn, from another process.
/// Creates the empty marker when it is absent; nothing waits for the drive.
pub fn request_wake(home: &Path) {
    let _ = disk::touch_marker(&wake_path(home));
}

pub(super) enum Wake {
    None,
    Databases {
        work: HashSet<String>,
        reset: HashSet<String>,
        look: HashSet<String>,
    },
    Explicit,
}

impl Wake {
    /// Whether it asks for more than a look on behalf of an app that is watching.
    pub(super) fn is_work(&self) -> bool {
        match self {
            Self::None => false,
            Self::Databases { work, reset, .. } => !work.is_empty() || !reset.is_empty(),
            Self::Explicit => true,
        }
    }
}

/// Take every pending wake. Only explicit and scoped retry wakes clear error backoffs.
pub(super) fn consume_wake(home: &Path) -> Wake {
    let reasons = PENDING.swap(0, Ordering::AcqRel);
    let DatabaseWakes { work, reset, look } = if reasons & WORK != 0 {
        std::mem::take(&mut *DATABASES.lock().unwrap_or_else(PoisonError::into_inner))
    } else {
        DatabaseWakes::default()
    };
    let marked = std::fs::remove_file(wake_path(home)).is_ok();
    if reasons & EXPLICIT != 0 || marked {
        Wake::Explicit
    } else if !work.is_empty() || !reset.is_empty() || !look.is_empty() {
        Wake::Databases { work, reset, look }
    } else {
        Wake::None
    }
}

fn wake_path(home: &Path) -> PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR).join(WAKE_FILE)
}

fn wake_pending(home: &Path) -> bool {
    PENDING.load(Ordering::Acquire) != 0 || wake_path(home).is_file()
}

/// Consume local wakes while opted out. Recheck after consuming to avoid
/// missing a concurrent re-enable that also created the wake marker.
pub(super) async fn pause_while_off(home: &Path) {
    let _ = consume_wake(home);
    if !crate::cloud::sync_enabled(home) {
        pause_unless_wake(home, Duration::from_secs(5)).await;
    }
}

/// Sleep up to `limit`, returning early when a wake arrives.
pub(super) async fn pause_unless_wake(home: &Path, limit: Duration) {
    let deadline = Instant::now() + limit;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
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
    }
}

/// Wait until `still_waiting` is false. No timer and no sleep.
///
/// The notify is armed before each check, so a wake that lands between the check and the
/// wait still ends that wait. A pending wake is consumed and the condition is checked again:
/// another waiter may have taken the same process-wide signal after this lane finished.
#[cfg(feature = "embedded")]
pub(crate) async fn await_until(home: &Path, mut still_waiting: impl FnMut() -> bool) {
    loop {
        let woken = WAKE.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if !still_waiting() {
            if wake_pending(home) {
                let _ = consume_wake(home);
            }
            return;
        }
        if wake_pending(home) {
            let _ = consume_wake(home);
            continue;
        }
        woken.await;
        let _ = consume_wake(home);
    }
}
