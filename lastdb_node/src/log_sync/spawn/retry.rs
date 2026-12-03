//! Sync deadlines belong to a database and to its current relay.
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use super::{IDLE_POLL, RETRY_BASE};
use crate::host::databases::READ_ACTIVITY_WINDOW;
use crate::host::Host;

const MAX_IDLE_POLL: Duration = Duration::from_secs(24 * 60 * 60);

const TRANSIENT_MAX: Duration = Duration::from_secs(60);
const FORBIDDEN_BASE: Duration = Duration::from_secs(15);
const FORBIDDEN_MAX: Duration = Duration::from_secs(300);
const PERMANENT_BASE: Duration = Duration::from_secs(30);
const PERMANENT_MAX: Duration = Duration::from_secs(600);

#[derive(Default)]
pub(super) struct Retries {
    relay: Option<String>,
    blocked: HashMap<String, Until>,
    streaks: HashMap<String, u32>,
}

enum Until {
    Retry(Instant),
    Poll(Poll),
    Upgrade,
}

struct Poll {
    at: Instant,
    checked_at: Instant,
    quiet_wait: Option<Duration>,
}

impl Retries {
    pub(super) fn select(&mut self, relay: Option<&str>) {
        if self.relay.as_deref() != relay {
            self.blocked.clear();
            self.streaks.clear();
            self.relay = relay.map(str::to_owned);
        }
    }

    pub(super) fn begin_round(&mut self, host: &Host) {
        let now = Instant::now();
        let alive = |id: &String| {
            host.databases.get(id).is_some() || host.databases.waiting_entry(id).is_some()
        };
        self.blocked.retain(|id, until| {
            if let Until::Poll(poll) = until {
                let Some(database) = host.databases.get(id) else {
                    return false;
                };
                // A read since this check can wake its database even if another
                // database kept the loop busy longer than the activity window.
                if database.last_read().is_some_and(|at| at >= poll.checked_at) {
                    poll.at = poll.at.min(poll.checked_at + READ_ACTIVITY_WINDOW);
                }
                return true;
            }
            !matches!(until, Until::Retry(at) if *at <= now) && alive(id)
        });
        self.streaks.retain(|id, _| alive(id));
    }

    pub(super) fn due(&self, id: &str) -> bool {
        match self.blocked.get(id) {
            None => true,
            Some(Until::Poll(poll)) => poll.at <= Instant::now(),
            Some(Until::Retry(_) | Until::Upgrade) => false,
        }
    }

    pub(super) fn poll_after(
        &mut self,
        id: &str,
        checked_at: Instant,
        active_wait: Option<Duration>,
        renewal_after: Option<Duration>,
    ) {
        self.streaks.remove(id);
        let (wait, quiet_wait) = if let Some(wait) = active_wait {
            (wait, None)
        } else {
            let previous = match self.blocked.get(id) {
                Some(Until::Poll(poll)) => poll.quiet_wait,
                _ => None,
            };
            let wait = previous.map_or(IDLE_POLL, |wait| (wait * 2).min(MAX_IDLE_POLL));
            (wait, Some(wait))
        };
        let wait = renewal_after.map_or(wait, |renewal| wait.min(renewal));
        self.blocked.insert(
            id.to_owned(),
            Until::Poll(Poll {
                at: checked_at + wait,
                checked_at,
                quiet_wait,
            }),
        );
    }

    /// Local work wakes its own databases without interrupting any error backoff.
    pub(super) fn wake_polls(&mut self, databases: &HashSet<String>) {
        let now = Instant::now();
        for id in databases {
            if let Some(Until::Poll(poll)) = self.blocked.get_mut(id) {
                poll.at = now;
                poll.quiet_wait = None;
            }
        }
    }

    /// A new entry can make this database's previous refusal irrelevant.
    pub(super) fn reset_databases(&mut self, databases: &HashSet<String>) {
        for id in databases {
            if !matches!(self.blocked.get(id), Some(Until::Upgrade)) {
                self.blocked.remove(id);
                self.streaks.remove(id);
            }
        }
    }

    /// Clear timed deadlines on an explicit wake while preserving `Upgrade` holds.
    pub(super) fn clear_timers(&mut self) {
        self.blocked
            .retain(|_, until| matches!(until, Until::Upgrade));
        self.streaks.clear();
    }

    pub(super) fn back_off_waiting(&mut self, id: &str) {
        self.blocked
            .insert(id.to_owned(), Until::Retry(Instant::now() + RETRY_BASE));
    }

    pub(super) fn back_off_transient(&mut self, id: &str) -> Duration {
        self.schedule(id, RETRY_BASE, TRANSIENT_MAX)
    }

    pub(super) fn back_off_permanent(&mut self, id: &str, status: u16) -> Duration {
        let (base, max) = if status == 403 {
            (FORBIDDEN_BASE, FORBIDDEN_MAX)
        } else {
            (PERMANENT_BASE, PERMANENT_MAX)
        };
        self.schedule(id, base, max)
    }

    fn schedule(&mut self, id: &str, base: Duration, max: Duration) -> Duration {
        let streak = self.streaks.entry(id.to_owned()).or_insert(0);
        let shift = (*streak).min(6);
        *streak = streak.saturating_add(1);
        let wait = base.checked_mul(1u32 << shift).map_or(max, |d| d.min(max));
        self.blocked
            .insert(id.to_owned(), Until::Retry(Instant::now() + wait));
        wait
    }

    pub(super) fn hold(&mut self, id: &str) {
        self.blocked.insert(id.to_owned(), Until::Upgrade);
    }

    pub(super) fn pause(&self) -> Duration {
        let now = Instant::now();
        self.blocked
            .values()
            .filter_map(|until| match until {
                Until::Retry(at) => Some(at.saturating_duration_since(now)),
                Until::Poll(poll) => Some(poll.at.saturating_duration_since(now)),
                Until::Upgrade => None,
            })
            .min()
            .unwrap_or(IDLE_POLL)
    }
}
