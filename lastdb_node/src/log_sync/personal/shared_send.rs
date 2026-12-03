//! The send step of a member's replica, using the database's publication policy.
//!
//! Queued proposals and direct writes use the same signed spool. If the current
//! grant no longer permits the write, keep it queued and report the refusal.

use mutation_log::Operation;

use super::{cited, outgoing, Ctx};
use crate::host::cloud_sync::BlockedUploadStatus;
use crate::log_sync::publish_state;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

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
        return outgoing::run(ctx, client, streams).await;
    }
    let book = cited::grant_book(&ctx.store).await?;
    let tip = format!("{:?}", book.latest().map(|tip| tip.entry_hash.to_hex()));
    if publish_state::uploads_held(id, Some(tip.as_str())) {
        // The refusal stays this database's status; only the queue positions move.
        ctx.host
            .cloud_sync
            .refresh_upload_queue(id, status.head, status.acked);
        return Ok(());
    }
    let (operation, entry_name, entry_names, roles) =
        if ctx.birth_entry.database_policy().is_publisher() {
            (
                Operation::Propose,
                "proposal",
                "proposals",
                "write or submit",
            )
        } else {
            (Operation::WriteDirect, "write", "writes", "write")
        };
    if !ctx.admits(&book, operation) {
        let message = cannot_deposit(pending, status.acked + 1, entry_name, entry_names, roles);
        ctx.host.cloud_sync.record_upload(
            id,
            status.head,
            status.acked,
            Some(message.clone()),
            Some(BlockedUploadStatus {
                writer_seq: status.acked + 1,
                authored_at_ms: None,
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
        Err(error) if error.contains("HTTP 403") => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %id,
                %error,
                "the relay refused this member's entries; sends wait"
            );
            publish_state::note_pending(id, left);
            publish_state::note_failure(id, &error);
            publish_state::hold_uploads(id, Some(tip));
            Ok(())
        }
        Err(error) => {
            publish_state::note_pending(id, left);
            publish_state::note_failure(id, &error);
            Err(error)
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
         not affected. They are uploaded when the publisher grants this node {roles} again."
    )
}
