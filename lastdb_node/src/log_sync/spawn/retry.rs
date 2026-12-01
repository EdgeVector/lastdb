//! Retry deadlines belong to a database and to the relay that refused its request.
use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::ACTIVE;
use crate::host::Host;

#[derive(Default)]
pub(super) struct Retries {
    relay: Option<String>,
    blocked: HashMap<String, Until>,
}

enum Until {
    Time(Instant),
    Upgrade,
}

impl Retries {
    pub(super) fn select(&mut self, relay: Option<&str>) {
        if self.relay.as_deref() != relay {
            self.blocked.clear();
            self.relay = relay.map(str::to_owned);
        }
    }

    pub(super) fn begin_round(&mut self, host: &Host) {
        let now = Instant::now();
        self.blocked.retain(|id, until| {
            !matches!(until, Until::Time(at) if *at <= now)
                && (host.databases.get(id).is_some() || host.databases.waiting_entry(id).is_some())
        });
    }

    pub(super) fn due(&self, id: &str) -> bool {
        !self.blocked.contains_key(id)
    }

    pub(super) fn back_off(&mut self, id: &str) {
        self.blocked
            .insert(id.to_owned(), Until::Time(Instant::now() + ACTIVE));
    }

    pub(super) fn hold(&mut self, id: &str) {
        self.blocked.insert(id.to_owned(), Until::Upgrade);
    }

    pub(super) fn pause(&self) -> Duration {
        let now = Instant::now();
        self.blocked
            .values()
            .filter_map(|until| match until {
                Until::Time(at) => Some(at.saturating_duration_since(now)),
                Until::Upgrade => None,
            })
            .min()
            .unwrap_or(ACTIVE)
    }
}
