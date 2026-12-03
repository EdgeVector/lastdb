//! Live, per-database read activity. Local reads signal sync without awaiting it.

use std::sync::Mutex;
use std::time::{Duration, Instant};

pub(super) const ACTIVE_POLL: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(crate) struct ReadActivity(Mutex<Option<Instant>>);

impl ReadActivity {
    /// The first read after a quiet period can advance the next cloud check.
    /// Subsequent reads renew interest without waking the scheduler each time.
    pub(crate) fn note_read(&self) {
        let was_active = {
            let mut last = self.0.lock().unwrap_or_else(|error| error.into_inner());
            let now = Instant::now();
            last.replace(now).is_some_and(|at| recent(at, now))
        };
        if !was_active {
            super::wake::wake_for_read();
        }
    }

    pub(super) fn active(&self, now: Instant) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_some_and(|at| recent(at, now))
    }
}

fn recent(at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) < ACTIVE_POLL
}
