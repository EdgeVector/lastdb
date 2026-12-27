//! Sync deadlines belong to a database and to its current relay.
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use super::{IDLE_POLL, RETRY_BASE};
use crate::host::databases::{READ_ACTIVITY_WINDOW, SHARED_READ_ACTIVITY_WINDOW};
use crate::host::Host;

const MAX_IDLE_POLL: Duration = Duration::from_secs(24 * 60 * 60);
/// Progressive active polling cadence for shared databases after activity or a fresh read.
const SHARED_ACTIVE_STEPS: [Duration; 4] = [
    Duration::from_secs(2),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(15),
];
const SHARED_PENDING_PROPOSAL_POLL: Duration = Duration::from_secs(15);
const SHARED_SUBMIT_IDLE_BASE: Duration = Duration::from_secs(30);
const SHARED_SUBMIT_IDLE_MAX: Duration = Duration::from_secs(60);

const TRANSIENT_MAX: Duration = Duration::from_secs(60);
/// A database that waits for its creation or grant asks again after 2, 4, 8, 16 s and then every
/// 30 s, so a share that is not granted yet (or no longer) costs the relay about two requests
/// a minute instead of thirty.
const WAITING_MAX: Duration = Duration::from_secs(30);
const FORBIDDEN_BASE: Duration = Duration::from_secs(15);
const FORBIDDEN_MAX: Duration = Duration::from_secs(300);
const PERMANENT_BASE: Duration = Duration::from_secs(30);
const PERMANENT_MAX: Duration = Duration::from_secs(600);

#[derive(Default)]
pub(super) struct Retries {
    relays: HashMap<String, String>,
    blocked: HashMap<String, Until>,
    streaks: HashMap<String, u32>,
}

pub(super) struct PollPlan {
    pub(super) checked_at: Instant,
    pub(super) immediate: bool,
    pub(super) fast_proof: bool,
    pub(super) had_activity: bool,
    pub(super) read_active: bool,
    pub(super) last_read: Option<Instant>,
    pub(super) shared: bool,
    pub(super) has_active_submitters: bool,
    pub(super) has_pending_proposals: bool,
    pub(super) due_after: Option<Duration>,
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
    active_step: usize,
}

impl Retries {
    pub(super) fn clear_all(&mut self) {
        self.relays.clear();
        self.blocked.clear();
        self.streaks.clear();
    }

    pub(super) fn select_database(&mut self, id: &str, relay: Option<&str>) {
        if let Some(url) = relay {
            if self.relays.get(id).map(String::as_str) != Some(url) {
                self.blocked.remove(id);
                self.streaks.remove(id);
                self.relays.insert(id.to_owned(), url.to_owned());
            }
        } else {
            self.relays.remove(id);
            self.blocked.remove(id);
            self.streaks.remove(id);
        }
    }

    pub(super) fn begin_round(&mut self, host: &Host) {
        let now = Instant::now();
        let alive = |id: &String| {
            host.databases.get(id).is_some() || host.databases.waiting_entry(id).is_some()
        };
        self.relays.retain(|id, _| alive(id));
        self.blocked.retain(|id, until| {
            if let Until::Poll(poll) = until {
                let Some(database) = host.databases.get(id) else {
                    return false;
                };
                // A read since this check can wake its database even if another
                // database kept the loop busy longer than the activity window.
                if database.last_read().is_some_and(|at| at >= poll.checked_at) {
                    let window = if database.is_shared() {
                        SHARED_READ_ACTIVITY_WINDOW
                    } else {
                        READ_ACTIVITY_WINDOW
                    };
                    poll.at = poll.at.min(poll.checked_at + window);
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

    pub(super) fn poll_after(&mut self, id: &str, plan: &PollPlan) {
        self.streaks.remove(id);
        let (prev_checked_at, prev_quiet, prev_step) =
            if let Some(Until::Poll(poll)) = self.blocked.get(id) {
                (Some(poll.checked_at), poll.quiet_wait, poll.active_step)
            } else {
                (None, None, 0)
            };
        let fresh_read = plan
            .last_read
            .is_some_and(|at| prev_checked_at.is_none_or(|prev_at| at >= prev_at));
        let (wait, quiet_wait, active_step) =
            next_poll_wait(plan, prev_quiet, prev_step, fresh_read);
        let wait = plan.due_after.map_or(wait, |due| wait.min(due));
        self.blocked.insert(
            id.to_owned(),
            Until::Poll(Poll {
                at: plan.checked_at + wait,
                checked_at: plan.checked_at,
                quiet_wait,
                active_step,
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
                poll.active_step = 0;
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
        self.schedule(id, RETRY_BASE, WAITING_MAX);
    }

    /// The database opened: the next refusal starts its backoff from the base again.
    pub(super) fn settled(&mut self, id: &str) {
        self.streaks.remove(id);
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
        self.pause_without(&BTreeSet::new())
    }

    /// The time until the first deadline of a database that is not in `busy`.
    pub(super) fn pause_without(&self, busy: &BTreeSet<String>) -> Duration {
        let now = Instant::now();
        self.blocked
            .iter()
            .filter(|(id, _)| !busy.contains(*id))
            .filter_map(|(_, until)| match until {
                Until::Retry(at) => Some(at.saturating_duration_since(now)),
                Until::Poll(poll) => Some(poll.at.saturating_duration_since(now)),
                Until::Upgrade => None,
            })
            .min()
            .unwrap_or(IDLE_POLL)
    }
}

fn next_poll_wait(
    plan: &PollPlan,
    prev_quiet: Option<Duration>,
    prev_step: usize,
    fresh_read: bool,
) -> (Duration, Option<Duration>, usize) {
    if plan.immediate {
        return (Duration::ZERO, None, 0);
    }
    if plan.fast_proof {
        return (RETRY_BASE, None, 0);
    }
    if plan.shared {
        let settled = SHARED_ACTIVE_STEPS.len();
        if plan.had_activity || fresh_read {
            return (SHARED_ACTIVE_STEPS[0], None, 1);
        }
        if let Some(&step) = SHARED_ACTIVE_STEPS.get(prev_step) {
            return (step, None, prev_step + 1);
        }
        if plan.has_pending_proposals {
            return (SHARED_PENDING_PROPOSAL_POLL, None, settled);
        }
        if plan.read_active {
            return (SHARED_ACTIVE_STEPS[settled - 1], None, settled);
        }
        if plan.has_active_submitters {
            let wait = prev_quiet.map_or(SHARED_SUBMIT_IDLE_BASE, |w| {
                (w * 2).min(SHARED_SUBMIT_IDLE_MAX)
            });
            return (wait, Some(wait), settled);
        }
        let wait = prev_quiet.map_or(IDLE_POLL, |w| (w * 2).max(IDLE_POLL).min(MAX_IDLE_POLL));
        return (wait, Some(wait), settled);
    }
    if plan.had_activity || plan.read_active {
        return (READ_ACTIVITY_WINDOW, None, 0);
    }
    let wait = prev_quiet.map_or(IDLE_POLL, |w| (w * 2).max(IDLE_POLL).min(MAX_IDLE_POLL));
    (wait, Some(wait), 0)
}

pub(super) fn fast_proof_relay(base: &str) -> bool {
    // Keep the fast pace for local, in-process relays only.
    reqwest::Url::parse(base).is_ok_and(|url| {
        url.host_str()
            .and_then(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok()
            })
            .is_some_and(|ip| ip.is_loopback())
    })
}

pub(super) fn next_due_after(
    renewal_at_ms: Option<u64>,
    inbox_due_at_ms: Option<u64>,
) -> Option<Duration> {
    let due = match (renewal_at_ms, inbox_due_at_ms) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }?;
    Some(Duration::from_millis(
        due.saturating_sub(crate::log_sync::chain_grant::now_ms()),
    ))
}
