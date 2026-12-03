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

use super::chain_grant::{self, now_ms};
use crate::host::Host;

/// Sign the renewals due now on the shared database `database_id` this node owns,
/// from the grant book its store's rows hold. Returns the last error.
pub(super) async fn renew_owned(
    host: &Host,
    store: &FoldDB,
    database_id: &str,
) -> Result<(), String> {
    let due = super::personal::cited::grant_book(store)
        .await?
        .due_renewals(now_ms());
    let mut last_error = Ok(());
    for newest in due {
        let grantee = newest.body.grantee;
        let renewed = Box::pin(chain_grant::author(
            host,
            database_id,
            grantee,
            String::new(),
            move |authored_at_ms, _| Ok(newest.renewal(authored_at_ms)),
        ))
        .await;
        if let Err(error) = renewed {
            let error = format!("grant renewal on {database_id}: {error:?}");
            tracing::warn!(target: "lastdbd::log_sync", %error, "grant renewal failed");
            last_error = Err(error);
        }
    }
    last_error
}
