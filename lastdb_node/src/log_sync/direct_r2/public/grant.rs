//! Public-read authorization after owner streams are applied.

use fold_db::fold_db_core::FoldDB;
use mutation_log::{Grantee, Role};

use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::personal::cited;

/// Require an in-force `any -> read` grant in the folded grant book.
///
/// The R2 read origin has no auth gate; this is the local product check that
/// the publisher still grants public read.
///
/// # Errors
/// Refuses a missing grant book or a database that is not publicly readable now.
pub(in crate::log_sync::direct_r2) async fn require_public_read(
    store: &FoldDB,
) -> Result<(), String> {
    let book = cited::grant_book(store).await?;
    let now = now_ms();
    let public = book.state().rows().any(|(grantee, role, until)| {
        matches!(grantee, Grantee::Any) && role == Role::Read && now < until
    });
    if public {
        Ok(())
    } else {
        Err("waiting for a grant: public read (any -> read) is not in force".into())
    }
}
