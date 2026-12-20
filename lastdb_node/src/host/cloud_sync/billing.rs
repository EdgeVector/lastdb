//! One payment check per home, independent of database count and local write frequency.
use std::time::{Duration, Instant};

use super::tracker::TrackerState;
use super::{is_payment_refusal, CloudSyncTracker};
use crate::cloud::{sync_enabled, PAYMENT_FAILED_MESSAGE};
use lastdb_cloud_api::auth::SubscriptionStatus;

const FIRST_RETRY: Duration = Duration::from_secs(30);
const RETRY_LIMIT: Duration = Duration::from_secs(10 * 60);

#[derive(Default)]
pub(super) struct Billing {
    pub(super) after_ms: Option<u64>,
    pub(super) unavailable: bool,
    next: Option<Instant>,
    wait: Duration,
}

fn billing_host(page: &str) -> Option<String> {
    reqwest::Url::parse(page)
        .ok()?
        .host_str()
        .map(str::to_owned)
}

impl TrackerState {
    pub(super) fn unavailable(&self) -> bool {
        (self.payment_failure() && self.billing.unavailable) || self.owned_errors().any(unavailable)
    }

    pub(super) fn payment_failure(&self) -> bool {
        self.payment_hold
            && self
                .owned_errors()
                .any(|err| err.contains(PAYMENT_FAILED_MESSAGE))
    }

    fn owned_errors(&self) -> impl Iterator<Item = &str> {
        self.boot_error
            .as_deref()
            .into_iter()
            .chain(self.turn_error.as_deref())
            .chain(
                self.databases
                    .values()
                    .filter(|db| db.owned)
                    .flat_map(|db| {
                        [
                            db.upload.last_error.as_deref(),
                            db.download.last_error.as_deref(),
                            db.last_turn_error.as_deref(),
                        ]
                        .into_iter()
                        .flatten()
                    }),
            )
    }

    pub(super) fn refresh_payment_hold(&mut self) {
        let hold = self.owned_errors().any(is_payment_refusal);
        self.payment_hold = hold;
    }
}

pub(super) fn unavailable(error: &str) -> bool {
    error.contains("HTTP 500")
        && error
            .find('{')
            .and_then(|at| serde_json::from_str::<relay_protocol::ErrorAnswer>(&error[at..]).ok())
            .is_some_and(|err| {
                err.code == relay_protocol::ErrorCode::Unavailable
                    && err.field.starts_with("payment.")
            })
}

impl CloudSyncTracker {
    pub(crate) fn billing_pause(&self, pause: Duration) -> Duration {
        let now = Instant::now();
        self.lock()
            .billing
            .next
            .filter(|at| *at > now)
            .map_or(pause, |at| pause.min(at.saturating_duration_since(now)))
    }

    /// Only check the local opt-out marker when a confirmed failure is outstanding.
    pub(crate) fn append_payment_headers(&self, headers: &mut Vec<(String, String)>) {
        let state = self.lock();
        if !state.payment_failure() || !sync_enabled(&state.home) {
            return;
        }
        headers.push(("LastDB-Cloud-Sync".into(), "payment_failed".into()));
        headers.push((
            "LastDB-Payment-Help".into(),
            crate::cloud::billing_page(state.environment.as_deref()).into(),
        ));
        if let Some(ms) = state.billing.after_ms {
            headers.push(("LastDB-Billing-After-Ms".into(), ms.to_string()));
        }
    }

    /// No account IDs, database details or provider errors on an app socket.
    pub(crate) fn billing_notice(&self) -> Option<lastdb_api::DatabasesSyncNotice> {
        let state = self.lock();
        if !sync_enabled(&state.home) {
            return Some(lastdb_api::DatabasesSyncNotice {
                state: "off".to_owned(),
                billing_after_ms: None,
                billing_host: None,
            });
        }
        let reason = if state.payment_failure() {
            "payment_failed"
        } else if state.unavailable() {
            "unavailable"
        } else if state.payment_hold {
            "payment_required"
        } else {
            return None;
        };
        Some(lastdb_api::DatabasesSyncNotice {
            state: reason.to_owned(),
            billing_after_ms: state.billing.after_ms.filter(|_| state.payment_failure()),
            billing_host: match (reason, state.environment.as_deref()) {
                ("payment_failed" | "payment_required", Some("dev")) => {
                    crate::profile::endpoints::dev_billing_page().and_then(billing_host)
                }
                ("payment_failed" | "payment_required", Some("prod")) => {
                    billing_host(crate::cloud::PAYMENT_HELP_URL)
                }
                _ => None,
            },
        })
    }

    /// An active reply wakes transfers immediately. Their own success clears their errors.
    pub(crate) async fn recheck_billing(&self, relay: &str) -> Option<Duration> {
        let home = {
            let mut state = self.lock();
            // Assess recovery after a complete turn. In-flight updates of a
            // single database must never reset the account retry budget.
            if !state.payment_failure() {
                state.billing = Billing::default();
                return None;
            }
            if !sync_enabled(&state.home) {
                return None;
            }
            let now = Instant::now();
            if let Some(next) = state.billing.next.filter(|at| *at > now) {
                return Some(next.saturating_duration_since(now));
            }
            let wait = state
                .billing
                .wait
                .saturating_mul(2)
                .clamp(FIRST_RETRY, RETRY_LIMIT);
            state.billing.wait = wait;
            state.billing.next = Some(now + wait);
            state.home.clone()
        };
        let answer = crate::cloud::refresh_billing(&home, relay).await;
        let mut state = self.lock();
        if !state.payment_failure() || !sync_enabled(&home) {
            return None;
        }
        state.billing.unavailable = answer.is_none();
        if let Some(reply) = answer {
            state.billing.after_ms = (reply.billing_after_ms > 0).then_some(reply.billing_after_ms);
            if reply.status == SubscriptionStatus::Active && !reply.payment_failed {
                return Some(Duration::ZERO);
            }
        }
        state
            .billing
            .next
            .map(|at| at.saturating_duration_since(Instant::now()))
    }
}
