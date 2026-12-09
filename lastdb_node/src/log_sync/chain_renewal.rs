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

use std::sync::{Mutex, PoisonError};

use fold_db::fold_db_core::FoldDB;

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
        // Re-inspect the grantee under the shared grant-signing lock so a concurrent
        // `remove_member` or fresh grant is never overwritten by a stale book read.
        let grantee = newest.body.grantee;
        let postponed = Mutex::new(None::<u64>);
        let renewed = Box::pin(chain_grant::author_optional(
            host,
            database_id,
            grantee,
            String::new(),
            |authored_at_ms, fresh_book| {
                let Some(current) = fresh_book
                    .newest()
                    .into_iter()
                    .find(|entry| entry.body.grantee == grantee)
                else {
                    return Ok(None);
                };
                let fresh_due = current
                    .body
                    .until_ms
                    .saturating_sub(current.period_ms() / 2);
                let check_now = now_ms();
                if !current.due_at(fresh_due.max(check_now.max(authored_at_ms))) {
                    return Ok(None);
                }
                if fresh_due > check_now {
                    *postponed.lock().unwrap_or_else(PoisonError::into_inner) = Some(fresh_due);
                    return Ok(None);
                }
                let body = current.renewal(authored_at_ms);
                if body.until_ms <= authored_at_ms {
                    return Ok(None);
                }
                Ok(Some(body))
            },
        ))
        .await;
        if let Some(later) = postponed
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
        {
            next_deadline = Some(next_deadline.map_or(later, |held: u64| held.min(later)));
        }
        match renewed {
            Ok(Some(reply))
                if reply.renew_until_ms.is_some_and(|ru| ru > reply.until_ms)
                    && reply.period_ms >= mutation_log::MIN_RENEWAL_PERIOD_MS =>
            {
                let next_due = reply.until_ms.saturating_sub(reply.period_ms / 2);
                next_deadline =
                    Some(next_deadline.map_or(next_due, |held: u64| held.min(next_due)));
            }
            Ok(_) => {}
            Err(error) => {
                let error = format!("grant renewal on {database_id}: {error:?}");
                tracing::warn!(target: "lastdbd::log_sync", %error, "grant renewal failed");
                last_error = Err(error);
            }
        }
    }
    last_error.map(|()| next_deadline)
}
