//! `sync`: the one call that moves data between this node and the cloud. Nothing syncs until the
//! app makes it.

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{run_on_worker, Node};
use crate::log_sync::sync_report::Ended;
use crate::log_sync::{DatabaseSync, SyncOutcome, SyncReport};

/// The hint after a sync that moved something, or that left a write unsent: someone is at work.
const ACTIVE: Duration = Duration::from_secs(5);
/// The hint after a sync that found nothing new.
const QUIET: Duration = Duration::from_secs(15);
/// The longest hint while the cloud does not answer.
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// A longer budget means this one, so that the deadline is a time the clock can hold.
const BUDGET_MAX: Duration = Duration::from_secs(60 * 60);

/// The sync that runs, if any. Calls that overlap share it.
#[derive(Default)]
pub(super) struct Flight {
    state: Mutex<State>,
    landed: Condvar,
}

#[derive(Default)]
struct State {
    running: bool,
    /// Syncs that ended.
    ended: u64,
    last: Option<Result<SyncReport, String>>,
    /// Syncs in a row that a database could not finish, for the hint.
    failures: u32,
}

impl Flight {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The result of the sync that runs, or `None` when the caller has to run one.
    fn join(&self) -> Option<Result<SyncReport, String>> {
        let mut state = self.lock();
        if !state.running {
            state.running = true;
            return None;
        }
        let seen = state.ended;
        while state.ended == seen {
            state = self
                .landed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.last.clone()
    }
}

/// Lands the flight however the sync ends, so no caller waits for ever.
struct Landing<'a> {
    flight: &'a Flight,
    result: Result<SyncReport, String>,
}

impl Drop for Landing<'_> {
    fn drop(&mut self) {
        let mut state = self.flight.lock();
        state.running = false;
        state.ended = state.ended.wrapping_add(1);
        state.last = Some(self.result.clone());
        self.flight.landed.notify_all();
    }
}

impl Node {
    /// Send what this node wrote, and read what others wrote, in every database that syncs.
    ///
    /// Every database gets one turn, and one that finds more goes on for up to `budget`. A turn
    /// that has started is finished, so the call can end later than `budget`. A database that
    /// could not finish says so in the report and does not stop the others. A call made while
    /// another sync runs waits for that one and returns its report. A database that is not in the
    /// report does not sync: this node has nowhere to send it yet.
    ///
    /// # Errors
    ///
    /// The node is closed, has no cloud connection, or a catch-up could not reopen the store.
    /// Being offline is not an error: it is the outcome of each database.
    pub fn sync(&self, budget: Duration) -> Result<SyncReport, String> {
        if let Some(shared) = self.flight.join() {
            return shared;
        }
        let mut landing = Landing {
            flight: &self.flight,
            result: Err("the sync stopped before it ended".into()),
        };
        landing.result = self.sync_now(budget);
        landing.result.clone()
    }

    fn sync_now(&self, budget: Duration) -> Result<SyncReport, String> {
        let now = Instant::now();
        let until = now + budget.min(BUDGET_MAX);
        let ended = if self.with_host(|host| Ok(host.direct_r2))? {
            super::direct_r2::sync(self, until)?
        } else {
            self.relay_turn()?
        };
        let moved = ended.values().any(|one| one.moved);
        let databases: Vec<DatabaseSync> = self.with_host(|host| {
            Ok(ended
                .into_iter()
                .map(|(id, one)| DatabaseSync {
                    unsent: host.databases.get(&id).map_or(0, |database| {
                        let status = database.store.db_ops().native_runtime().accepted_status();
                        status.head.saturating_sub(status.acked)
                    }),
                    id,
                    outcome: one.outcome,
                    reason: one.reason,
                    more: one.more,
                })
                .collect())
        })?;
        let next = self.next_in(&databases, moved);
        Ok(SyncReport {
            databases,
            next_in_ms: u64::try_from(next.as_millis()).unwrap_or(u64::MAX),
        })
    }

    /// One turn of a home that is still on the relay. It moves to Direct Sync when it can.
    fn relay_turn(&self) -> Result<BTreeMap<String, Ended>, String> {
        let (ended, connected) = self.with_host(|host| {
            // A home where someone switched sync off is not a home without a connection.
            let connected =
                host.relay_base_url().is_some() || !crate::cloud::sync_enabled(&host.home);
            let host = Arc::clone(host);
            let ended = run_on_worker(&self.rt, async move {
                Ok(crate::log_sync::sync_once(&host).await)
            })?;
            Ok((ended, connected))
        })?;
        // A received database can name its own relay, so an entry shows that something syncs.
        if ended.is_empty() && !connected {
            return Err("this home has no cloud connection, so nothing syncs".into());
        }
        if crate::in_process::requested(&self.home) {
            self.catch_up_in_process()?;
        }
        self.move_to_direct()?;
        Ok(ended)
    }

    /// When the next sync is worth its cost. A refusal that only a person can end, such as one
    /// for access or payment, does not change it.
    fn next_in(&self, databases: &[DatabaseSync], moved: bool) -> Duration {
        let any = |test: fn(&DatabaseSync) -> bool| databases.iter().any(test);
        let mut state = self.flight.lock();
        let held = any(|one| matches!(one.outcome, SyncOutcome::Offline | SyncOutcome::Failed));
        // One stuck database must not slow down the others.
        if held && !any(|one| one.outcome == SyncOutcome::Ok) {
            state.failures = state.failures.saturating_add(1);
            let wait = Duration::from_secs(1 << state.failures.min(6));
            return wait.min(BACKOFF_MAX);
        }
        state.failures = 0;
        if any(|one| one.more) {
            Duration::ZERO
        } else if moved || any(|one| one.outcome == SyncOutcome::Ok && one.unsent > 0) {
            ACTIVE
        } else {
            QUIET
        }
    }
}
