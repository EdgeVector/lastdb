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

use super::chain_grant::{self, now_ms};
use super::history_store::HistoryMap;
use crate::host::owned::RegisteredDatabase;
use crate::host::Host;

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
        let Some(due) = histories.peek_with(&database.id, |history| {
            history.grant_book().due_renewals(now)
        }) else {
            continue;
        };
        for newest in due {
            let grantee = newest.body.grantee;
            let renewed = Box::pin(chain_grant::author(
                host,
                &database.id,
                grantee,
                move |authored_at_ms, _| Ok(newest.renewal(authored_at_ms)),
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
