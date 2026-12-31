//! The send step of a member's replica.
//!
//! Queued proposals and direct writes use the same signed spool. If the current
//! grant no longer permits the write, keep it queued and report the refusal.

use mutation_log::{Operation, SignedEntry};

use super::{cited, Ctx};

const GRANT_REFUSED: &str = "the current grant does not permit a queued data entry";

/// A member may send a data segment only when each signed entry is admitted.
/// Other operations still use the ordinary individual append checks.
pub(super) async fn authorize_segments(
    ctx: &Ctx<'_>,
    entries: &[SignedEntry],
) -> Result<(), String> {
    let book = cited::grant_book(&ctx.store).await?;
    for entry in entries {
        if matches!(entry, SignedEntry::Data { .. })
            && !ctx.admits(&book, Operation::Deposit(entry))
        {
            return Err(GRANT_REFUSED.into());
        }
    }
    Ok(())
}

/// Why the current grant keeps `entries` queued, or `None` when it admits them. The owner
/// is always admitted.
pub(super) async fn refusal(
    ctx: &Ctx<'_>,
    entries: &[SignedEntry],
) -> Result<Option<String>, String> {
    if ctx.may(Operation::DepositSegment) {
        return Ok(None);
    }
    match authorize_segments(ctx, entries).await {
        Ok(()) => return Ok(None),
        Err(error) if error != GRANT_REFUSED => return Err(error),
        Err(_) => {}
    }
    let book = cited::grant_book(&ctx.store).await?;
    if ctx.admits(&book, Operation::WriteDirect) || ctx.admits(&book, Operation::Propose) {
        return Ok(Some(GRANT_REFUSED.into()));
    }
    let status = ctx.runtime.accepted_status();
    let pending = status.head.saturating_sub(status.acked);
    let (one, many, roles) = ("entry", "entries", "write or submit");
    Ok(Some(cannot_deposit(
        pending,
        status.acked + 1,
        one,
        many,
        roles,
    )))
}

/// Explain why the member's signed entries are still queued.
fn cannot_deposit(count: u64, seq: u64, singular: &str, plural: &str, roles: &str) -> String {
    let what = if count == 1 {
        format!("1 {singular} of this device stream is not uploaded")
    } else {
        format!("{count} {plural} of this device stream are not uploaded")
    };
    format!(
        "{what}, from entry {seq}: this node's role is read or removed, and the relay takes \
         entries only from a member that holds {roles}. Reading and other databases are \
         not affected. They are uploaded when the owner grants this node {roles} again."
    )
}
