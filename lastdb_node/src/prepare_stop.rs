//! The write hold of a drain before a stop.
//!
//! `POST /api/v1/system/prepare-stop` makes the daemon refuse new writes while an
//! updater uploads what the spool holds. This module keeps the one hold of the
//! process. A write enters through [`admit`] and holds the returned guard until it
//! has committed, so the caller that began the hold can wait for the writes that
//! were already past the gate. The hold ends on [`cancel`], or when its time
//! passes. A refused write leaves nothing behind: the caller retries it.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

/// The `retry_after_ms` in the refusal body.
pub const RETRY_AFTER_MS: u64 = lastdb_api::limits::UPGRADING_RETRY_AFTER_MS;
/// The longest upload the daemon waits for in one call.
pub const MAX_DEADLINE_MS: u64 = 600_000;
/// The longest hold of one call.
pub const MAX_HOLD_MS: u64 = 3_600_000;

/// The end of the hold in milliseconds since [`anchor`], or 0 when no hold is set.
static HOLD_UNTIL_MS: AtomicU64 = AtomicU64::new(0);
/// Monotonic hold generation. Advances on every new hold and every cancel so a
/// late drain can never overwrite a newer generation's state.
static GENERATION: AtomicU64 = AtomicU64::new(0);
/// Writes that passed the gate and have not finished.
static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);
/// Serializes concurrent `prepare-stop` drains so a second caller waits for an
/// in-flight drain to finish instead of observing half-drained state.
static DRAIN_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

struct HoldState {
    draining: bool,
    drained_upload: bool,
    detail: String,
}

impl HoldState {
    const fn new() -> Self {
        Self {
            draining: false,
            drained_upload: false,
            detail: String::new(),
        }
    }
}

/// Synchronized drain status and detail for the current hold generation.
static STATE: Mutex<HoldState> = Mutex::new(HoldState::new());

fn lock_state() -> MutexGuard<'static, HoldState> {
    STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn drain_lock() -> &'static tokio::sync::Mutex<()> {
    DRAIN_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn anchor() -> Instant {
    static ANCHOR: OnceLock<Instant> = OnceLock::new();
    *ANCHOR.get_or_init(Instant::now)
}

/// Milliseconds since the anchor, never 0, so 0 can mean "no hold".
fn now_ms() -> u64 {
    u64::try_from(anchor().elapsed().as_millis()).unwrap_or(u64::MAX - 1) + 1
}

/// True while the hold is set and its time has not passed.
#[must_use]
pub fn holding() -> bool {
    let until = HOLD_UNTIL_MS.load(Ordering::SeqCst);
    until != 0 && now_ms() < until
}

/// Current monotonic hold generation.
#[must_use]
pub fn generation() -> u64 {
    GENERATION.load(Ordering::SeqCst)
}

/// A write that passed the gate. Dropping it ends the write.
pub struct WriteGuard(());

impl Drop for WriteGuard {
    fn drop(&mut self) {
        IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The gate of every write. `None` while the hold is set.
///
/// The write counts itself before it looks at the hold, and [`begin`] sets the
/// hold before it looks at the count, so one of the two always sees the other.
pub fn admit() -> Option<WriteGuard> {
    IN_FLIGHT.fetch_add(1, Ordering::SeqCst);
    let guard = WriteGuard(());
    if holding() {
        return None;
    }
    Some(guard)
}

/// Wait up to `limit` for any in-flight `prepare-stop` drain to finish and take
/// exclusive ownership of the drain lane.
pub async fn lock_drain(limit: Duration) -> Option<tokio::sync::MutexGuard<'static, ()>> {
    let mutex = drain_lock();
    if let Ok(guard) = mutex.try_lock() {
        return Some(guard);
    }
    tokio::time::timeout(limit, mutex.lock()).await.ok()
}

/// Active drain ownership. Dropping it clears the draining flag and releases
/// the drain serialization lock even on timeout or cancellation.
pub struct DrainGuard {
    generation: u64,
    refreshed: bool,
    finished: bool,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

impl DrainGuard {
    /// Generation owned by this drain.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// True when this drain reused an already-active hold (for example, to run
    /// an upload pass after an earlier `upload: false` hold).
    #[must_use]
    pub fn refreshed(&self) -> bool {
        self.refreshed
    }

    /// Record the drain outcome for this generation and release the drain lane.
    pub fn finish(mut self, text: &str, uploaded: bool) {
        let mut state = lock_state();
        if GENERATION.load(Ordering::SeqCst) == self.generation {
            state.draining = false;
            if holding() {
                state.detail = text.to_owned();
                if uploaded {
                    state.drained_upload = true;
                }
            }
        }
        self.finished = true;
    }
}

impl Drop for DrainGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut state = lock_state();
            if GENERATION.load(Ordering::SeqCst) == self.generation {
                state.draining = false;
            }
        }
    }
}

/// Outcome of entering [`begin`] while holding the drain lock.
pub enum Begin {
    /// A new hold or upload pass must run under the returned guard.
    Drain(DrainGuard),
    /// The hold was already active and drained; its expiry has been extended.
    AlreadyDrained {
        /// Detail recorded by the completed drain.
        detail: String,
    },
}

/// Set or extend the hold for `hold`. Must be called with the lock returned by
/// [`lock_drain`]. When already held and drained, refreshes `HOLD_UNTIL_MS` to
/// at least `now + hold` without allowing an expiry gap.
pub fn begin(
    lock: tokio::sync::MutexGuard<'static, ()>,
    hold: Duration,
    want_upload: bool,
) -> Begin {
    let mut state = lock_state();
    let ms = u64::try_from(hold.as_millis()).unwrap_or(u64::MAX / 2);
    let prev = HOLD_UNTIL_MS.load(Ordering::SeqCst);
    let now = now_ms();
    if prev != 0 && now < prev {
        let extended = prev.max(now.saturating_add(ms));
        HOLD_UNTIL_MS.store(extended, Ordering::SeqCst);
        // Re-check monotonic time against `prev` after storing: if `now_ms() < prev`
        // still holds, the hold was active continuously with zero gap for `admit`.
        if now_ms() < prev {
            if !want_upload || state.drained_upload {
                return Begin::AlreadyDrained {
                    detail: state.detail.clone(),
                };
            }
            let generation = GENERATION.load(Ordering::SeqCst);
            state.draining = true;
            return Begin::Drain(DrainGuard {
                generation,
                refreshed: true,
                finished: false,
                _lock: lock,
            });
        }
    }
    let generation = GENERATION.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
    state.detail.clear();
    state.drained_upload = false;
    state.draining = true;
    HOLD_UNTIL_MS.store(now_ms().saturating_add(ms), Ordering::SeqCst);
    Begin::Drain(DrainGuard {
        generation,
        refreshed: false,
        finished: false,
        _lock: lock,
    })
}

/// Result of attempting to cancel the hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelResult {
    /// The hold was cleared (or was not set).
    Cancelled {
        /// Whether a hold was active immediately before cancel.
        was_holding: bool,
    },
    /// A `prepare-stop` drain is actively in flight and cannot be clobbered.
    DrainInProgress,
}

/// End the hold unless a drain is actively running.
pub fn cancel() -> CancelResult {
    let mut state = lock_state();
    if state.draining {
        return CancelResult::DrainInProgress;
    }
    let was_holding = holding();
    HOLD_UNTIL_MS.store(0, Ordering::SeqCst);
    GENERATION.fetch_add(1, Ordering::SeqCst);
    state.detail.clear();
    state.drained_upload = false;
    CancelResult::Cancelled { was_holding }
}

/// Wait until no write is in flight, or until `limit` passes. Returns the count
/// of writes still in flight.
pub async fn wait_idle(limit: Duration) -> usize {
    let end = Instant::now() + limit;
    loop {
        let n = IN_FLIGHT.load(Ordering::SeqCst);
        if n == 0 || Instant::now() >= end {
            return n;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Remember what the drain said, only if `generation` is still active.
pub fn set_detail(generation: u64, text: &str) {
    let mut state = lock_state();
    if GENERATION.load(Ordering::SeqCst) == generation && holding() {
        state.detail = text.to_owned();
    }
}

/// What the last drain said.
#[must_use]
pub fn detail() -> String {
    lock_state().detail.clone()
}
