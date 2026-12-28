//! The send step of a member's replica.
//!
//! Queued proposals and direct writes use the same signed spool. If the current
//! grant no longer permits the write, keep it queued and report the refusal.

use mutation_log::{Operation, SignedEntry};

use super::{cited, outgoing, Ctx};
use crate::host::cloud_sync::BlockedUploadStatus;
use crate::log_sync::publish_state;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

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

/// Send the signed entries of the replica, and keep its publish report.
pub(super) async fn member(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), String> {
    let id = ctx.database_id.as_str();
    let status = ctx.runtime.accepted_status();
    let pending = status.head.saturating_sub(status.acked);
    publish_state::note_pending(id, pending);
    if pending == 0 {
        return outgoing::run(ctx, client, streams)
            .await
            .map_err(String::from);
    }
    let book = cited::grant_book(&ctx.store).await?;
    let tip = format!("{:?}", book.latest().map(|tip| tip.entry_id.to_hex()));
    if publish_state::uploads_held(id, Some(tip.as_str())) {
        // The refusal stays this database's status; only the queue positions move.
        ctx.host
            .cloud_sync
            .refresh_upload_queue(id, status.head, status.acked);
        return Ok(());
    }
    let can_write = ctx.admits(&book, Operation::WriteDirect);
    let can_propose = ctx.admits(&book, Operation::Propose);
    if !can_write && !can_propose {
        let (entry_name, entry_names, roles) = ("entry", "entries", "write or submit");
        let message = cannot_deposit(pending, status.acked + 1, entry_name, entry_names, roles);
        ctx.host.cloud_sync.record_upload(
            id,
            status.head,
            status.acked,
            Some(message.clone()),
            Some(BlockedUploadStatus {
                seq: status.acked + 1,
                time_ms: None,
                reason: message,
            }),
            false,
        );
        return Ok(());
    }
    let sent = outgoing::run(ctx, client, streams).await;
    let after = ctx.runtime.accepted_status();
    let left = after.head.saturating_sub(after.acked);
    match sent {
        Ok(()) => {
            publish_state::note_confirmed(id, left);
            Ok(())
        }
        Err(error) if error.is_forbidden() => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %id,
                %error,
                "the relay refused this member's entries; sends wait"
            );
            publish_state::note_pending(id, left);
            publish_state::note_failure(id, &error.message);
            publish_state::hold_uploads(id, Some(tip));
            Ok(())
        }
        Err(error) if error.message == GRANT_REFUSED => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %id,
                %error,
                "the current grant does not permit queued entries; sends wait"
            );
            publish_state::note_pending(id, left);
            publish_state::note_failure(id, &error.message);
            publish_state::hold_uploads(id, Some(tip));
            Ok(())
        }
        Err(error) => {
            publish_state::note_pending(id, left);
            publish_state::note_failure(id, &error.message);
            Err(error.into())
        }
    }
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
