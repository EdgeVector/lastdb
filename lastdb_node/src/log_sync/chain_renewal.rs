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

use fold_db::fold_db_core::FoldDB;

use super::chain_error::ChainError;
use super::chain_grant::{self, now_ms};
use crate::host::Host;

/// Sign the renewals due now on the shared database `database_id` this node owns,
/// from the grant book its store's rows hold and return the next deadline.
pub(super) async fn renew_owned(
    host: &Host,
    store: &FoldDB,
    database_id: &str,
) -> Result<Option<u64>, String> {
    let now = now_ms();
    let book = super::personal::cited::grant_book(store).await?;
    let mut next_deadline = None;
    let mut last_error = Ok(());
    for newest in book.newest() {
        let due = newest.body.until_ms.saturating_sub(newest.period_ms() / 2);
        if !newest.due_at(due.max(now)) {
            continue;
        }
        if due > now {
            next_deadline = Some(next_deadline.map_or(due, |held: u64| held.min(due)));
            continue;
        }
        // Authoring a renewal wakes the loop, whose next turn sees the new grant.
        let grantee = newest.body.grantee;
        let renewed = Box::pin(chain_grant::author(
            host,
            database_id,
            grantee,
            String::new(),
            move |authored_at_ms, _| {
                let body = newest.renewal(authored_at_ms);
                if body.until_ms <= authored_at_ms {
                    return Err(ChainError::Invalid(
                        "grant renewal window has already passed",
                    ));
                }
                Ok(body)
            },
        ))
        .await;
        if let Err(error) = renewed {
            let error = format!("grant renewal on {database_id}: {error:?}");
            tracing::warn!(target: "lastdbd::log_sync", %error, "grant renewal failed");
            last_error = Err(error);
        }
    }
    last_error.map(|()| next_deadline)
}
