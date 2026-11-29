//! Renewal of grants on the owner's devices.
//!
//! A grant ends at its grant end (`until_ms`), at most one grant period after it
//! was signed. While its renew-until (`renew_until_ms`) is ahead, any owner device
//! renews it: when the grantee's newest grant ends within half a period, the
//! device signs a new grant that copies the role and renew-until and ends one
//! period later (never past renew-until). A device that sees a fresh renewal from
//! another owner device skips, because the newest grant then ends later. A role
//! change is a new grant; renewal copies the newest role, so a weaker role takes
//! over from the next period. Removing a member sets renew-until to now, which
//! stops renewal. The relay checks only the grant end.

use mutation_log::{GrantBody, NewestGrant, VerifiedHistory};

use super::chain_grant::{self, now_ms};
use super::history_store::HistoryMap;
use crate::host::owned::RegisteredDatabase;
use crate::host::Host;

/// A period shorter than this is not renewed.
const MIN_PERIOD_MS: u64 = 1_000;

/// One pass over the grants of every owned shareable database: decide the due
/// renewals from the history held in memory, then sign each. Returns the last error.
pub(super) async fn renew_owned(
    host: &Host,
    histories: &HistoryMap,
    owned: &[RegisteredDatabase],
) -> Option<String> {
    let mut last_error = None;
    for database in owned.iter().filter(|database| database.kind == "shareable") {
        let now = now_ms();
        let Some(due) = histories.peek_with(&database.id, |history| due(history, now)) else {
            continue;
        };
        for newest in due {
            let grantee = newest.body.grantee;
            let renewed = Box::pin(chain_grant::author(
                host,
                &database.id,
                grantee,
                move |authored_at_ms, _| Ok(renewal(&newest, authored_at_ms)),
            ))
            .await;
            if let Err(error) = renewed {
                let error = format!("grant renewal on {}: {error:?}", database.id);
                tracing::warn!(target: "lastdbd::log_sync", %error, "grant renewal failed");
                last_error = Some(error);
            }
        }
    }
    last_error
}

/// The newest grants that are due for renewal at `now`.
fn due(history: &VerifiedHistory, now: u64) -> Vec<NewestGrant> {
    history
        .newest_grants()
        .into_iter()
        .filter(|newest| {
            let Some(renew_until) = newest.body.renew_until_ms else {
                return false;
            };
            let period = newest.period_ms();
            renew_until > now
                && newest.body.until_ms < renew_until
                && period >= MIN_PERIOD_MS
                && newest.body.until_ms.saturating_sub(now) <= period / 2
        })
        .collect()
}

/// The renewal of `newest`, signed at `authored_at_ms`: the same grantee, role and
/// renew-until, and a grant end one period later, never past renew-until.
fn renewal(newest: &NewestGrant, authored_at_ms: u64) -> GrantBody {
    let renew_until = newest.body.renew_until_ms.unwrap_or(newest.body.until_ms);
    GrantBody {
        until_ms: authored_at_ms
            .saturating_add(newest.period_ms())
            .min(renew_until),
        ..newest.body.clone()
    }
}
