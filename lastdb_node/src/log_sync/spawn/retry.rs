//! Sync deadlines belong to a database and to its current relay.
use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::{IDLE_POLL, RETRY_BASE};
use crate::host::Host;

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
    Poll(Instant),
    Upgrade,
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
            !matches!(until, Until::Retry(at) | Until::Poll(at) if *at <= now) && alive(id)
        });
        self.streaks.retain(|id, _| alive(id));
    }

    pub(super) fn due(&self, id: &str) -> bool {
        !self.blocked.contains_key(id)
    }

    pub(super) fn poll_after(&mut self, id: &str, wait: Duration) {
        self.streaks.remove(id);
        self.blocked
            .insert(id.to_owned(), Until::Poll(Instant::now() + wait));
    }

    /// Local work can wake sleeping polls without interrupting any error backoff.
    pub(super) fn clear_polls(&mut self) {
        self.blocked
            .retain(|_, until| !matches!(until, Until::Poll(_)));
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
                Until::Retry(at) | Until::Poll(at) => Some(at.saturating_duration_since(now)),
                Until::Upgrade => None,
            })
            .min()
            .unwrap_or(IDLE_POLL)
    }
}
