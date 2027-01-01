//! Report a finished Direct Sync turn and choose how long a refused database waits.

use std::time::Duration;

use crate::host::Host;
use crate::log_sync::direct_r2::{texts, AdmissionError};
use crate::log_sync::personal;

pub(super) const HOLD: Duration = Duration::from_secs(600);
pub(super) const DISCONNECTED: &str = "Direct Sync paused because the cloud connection changed";
pub(super) const CONFLICT: &str =
    "Direct Sync writer stream conflict. Staged writes are preserved.";

/// The local write position, or `None` when the database is not open.
pub(super) fn position(host: &Host, id: &str) -> Option<(u64, u64)> {
    let database = host.databases.get(id)?;
    let status = database.store.db_ops().native_runtime().accepted_status();
    Some((status.head, status.acked))
}

pub(super) fn report_error(host: &Host, id: &str, head: u64, acked: u64, reason: &str) {
    host.cloud_sync.record_error(reason);
    let error = (acked < head).then(|| reason.to_owned());
    host.cloud_sync
        .record_upload(id, head, acked, error, None, true);
    host.cloud_sync
        .record_turn(id, Some(reason.to_owned()), true);
}

pub(super) fn refusal(error: &AdmissionError, prior: Option<Duration>) -> (String, Duration) {
    if error.message == DISCONNECTED {
        return (error.message.clone(), HOLD);
    }
    if error.message == texts::NO_LONGER_MEMBER {
        return (texts::NO_LONGER_MEMBER.to_owned(), HOLD);
    }
    if error.is_payment() || error.is_retired() {
        return (personal::normalize_error(&error.message), HOLD);
    }
    // A removed member's location call is HTTP 403 once its grant has ended.
    if error.is_forbidden() {
        return (texts::NO_LONGER_MEMBER.to_owned(), HOLD);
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
