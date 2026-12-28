//! Classify a Direct Sync turn failure from typed admission status.

use std::time::Duration;

use super::super::AdmissionError;
use crate::log_sync::personal;

const HOLD: Duration = Duration::from_secs(600);
const DISCONNECTED: &str = "Direct Sync paused because the cloud connection changed";
const CONFLICT: &str = "Direct Sync writer stream conflict. Staged writes are preserved.";

pub(super) fn refusal(error: &AdmissionError, prior: Option<Duration>) -> (String, Duration) {
    if error.message == DISCONNECTED || error.message == CONFLICT {
        return (error.message.clone(), HOLD);
    }
    if error.is_payment() || error.is_retired() {
        return (personal::normalize_error(&error.message), HOLD);
    }
    if error.is_client_refusal() {
        return (
            "Direct Sync admission refused. Local writes stay queued.".into(),
            HOLD,
        );
    }
    let wait = prior
        .unwrap_or(Duration::from_secs(1))
        .saturating_mul(2)
        .min(Duration::from_secs(60));
    (
        "Direct Sync failed. Pending work is preserved.".into(),
        wait,
    )
}
