//! One payment check per home, independent of database count and local write frequency.
//! A healthy home asks about once a day. A home under a payment hold asks with a backoff.
use std::time::{Duration, Instant};

use super::tracker::TrackerState;
use super::{is_payment_refusal, CloudSyncTracker};
use crate::cloud::{free_months_end_within, sync_enabled, PAYMENT_FAILED_MESSAGE};
use lastdb_cloud_api::auth::SubscriptionStatus;

const FIRST_RETRY: Duration = Duration::from_secs(30);
const RETRY_LIMIT: Duration = Duration::from_secs(10 * 60);
const HEALTHY_CHECK: Duration = Duration::from_secs(24 * 60 * 60);
const HEALTHY_RETRY: Duration = Duration::from_secs(60 * 60);
const FREE_REMINDER: Duration = Duration::from_secs(14 * 24 * 60 * 60);

#[derive(Default)]
pub(super) struct Billing {
    pub(super) after_ms: Option<u64>,
    pub(super) unavailable: bool,
    /// The end of the no-charge period in the last payment status reply.
    pub(super) free_until_ms: Option<u64>,
    /// The next check while a hold is outstanding.
    next: Option<Instant>,
    wait: Duration,
    /// The next check of a healthy home. A hold that comes and goes leaves it alone.
    healthy_next: Option<Instant>,
}

impl Billing {
    fn end_hold(&mut self) {
        *self = Self {
            free_until_ms: self.free_until_ms,
            healthy_next: self.healthy_next,
            ..Self::default()
        };
    }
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
    /// Ask the next billing check to run now instead of waiting for `HEALTHY_CHECK`.
    pub(crate) fn refresh_billing_now(&self) {
        let mut state = self.lock();
        state.billing.healthy_next = None;
        state.billing.next = None;
    }

    pub(crate) fn billing_pause(&self, pause: Duration) -> Duration {
        let now = Instant::now();
        self.lock()
            .billing
            .next
            .filter(|at| *at > now)
            .map_or(pause, |at| pause.min(at.saturating_duration_since(now)))
    }

    /// Only check the local opt-out marker when there is something to say.
    pub(crate) fn append_payment_headers(&self, headers: &mut Vec<(String, String)>) {
        let state = self.lock();
        let failed = state.payment_failure();
        // A hold with a deletion date and no failed payment: the free months ended.
        let ended = !failed && state.payment_hold && state.billing.after_ms.is_some();
        let ending = state
            .billing
            .free_until_ms
            .filter(|&ms| !state.payment_hold && free_months_end_within(ms, FREE_REMINDER));
        if !(failed || ended || ending.is_some()) || !sync_enabled(&state.home) {
            return;
        }
        if let Some(ms) = ending {
            headers.push(("LastDB-Free-Until-Ms".into(), ms.to_string()));
            return;
        }
        let reason = if failed {
            "payment_failed"
        } else {
            "free_ended"
        };
        headers.push(("LastDB-Cloud-Sync".into(), reason.into()));
        if failed {
            headers.push((
                "LastDB-Payment-Help".into(),
                crate::cloud::billing_page(state.environment.as_deref()).into(),
            ));
        }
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
            billing_after_ms: state.billing.after_ms.filter(|_| state.payment_hold),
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

    /// Under a hold, an active reply wakes transfers immediately and their own success clears
    /// their errors. A healthy home asks only for the end of a no-charge period, and a failure
    /// of that check changes nothing else.
    pub(crate) async fn recheck_billing(&self, relay: &str) -> Option<Duration> {
        let (home, held) = {
            let mut state = self.lock();
            let held = state.payment_hold;
            // Assess recovery after a complete turn. In-flight updates of a
            // single database must never reset the account retry budget.
            if !held {
                state.billing.end_hold();
            }
            if !sync_enabled(&state.home) {
                return None;
            }
            let now = Instant::now();
            if held {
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
            } else {
                if state.billing.healthy_next.is_some_and(|at| at > now) {
                    return None;
                }
                state.billing.healthy_next = Some(now + HEALTHY_CHECK);
            }
            (state.home.clone(), held)
        };
        let answer = crate::cloud::refresh_billing(&home, relay).await;
        let mut state = self.lock();
        if !sync_enabled(&home) {
            return None;
        }
        if let Some(reply) = &answer {
            let in_free_period = matches!(
                reply.status,
                SubscriptionStatus::Active | SubscriptionStatus::Trialing
            ) && !reply.payment_failed
                && reply.free_until_ms > 0;
            state.billing.free_until_ms = in_free_period.then_some(reply.free_until_ms);
        }
        if !held {
            if answer.is_none() {
                state.billing.healthy_next = Some(Instant::now() + HEALTHY_RETRY);
            }
            return None;
        }
        if !state.payment_hold {
            return None;
        }
        state.billing.unavailable = answer.is_none();
        if let Some(reply) = answer {
            // A failed payment that the refusal did not name is not an ended free period.
            let known = state.payment_failure() || !reply.payment_failed;
            state.billing.after_ms =
                (known && reply.billing_after_ms > 0).then_some(reply.billing_after_ms);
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
