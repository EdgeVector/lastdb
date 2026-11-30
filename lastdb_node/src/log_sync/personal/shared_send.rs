//! The send step of a member's replica: its proposals go up from the replica's
//! spool with the personal sender (`outgoing`).
//!
//! The relay takes entries only from a member whose grant lets it propose. When
//! the grants the replica holds give this node `read` or nothing, the proposals
//! stay in the spool and the status says why; no request is made. When the
//! relay refuses them (`HTTP 403`), the refusal is this database's status, the
//! sends wait for 30 seconds or until the grants change, and the turn does not
//! fail, so the other databases keep their pace.

use mutation_log::{admit, NodeKey, Operation};

use super::{cited, outgoing, Ctx};
use crate::host::cloud_sync::BlockedUploadStatus;
use crate::log_sync::publish_state;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// Send the proposals of the replica, and keep its publish report.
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
    let node = NodeKey::from_bytes(ctx.host.keypair.public_key_bytes());
    let owner = cited::birth(&ctx.store)
        .await?
        .map(|birth| birth.header().node_key);
    let now = crate::log_sync::chain_grant::now_ms();
    if admit(&node, owner.as_ref(), book.state(), now, Operation::Propose).is_err() {
        let message = cannot_deposit(pending, status.acked + 1);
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
                "the relay refused this member's proposals; sends wait"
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

/// Why proposals wait when this node's role does not let it propose.
fn cannot_deposit(count: u64, seq: u64) -> String {
    let what = if count == 1 {
        "1 proposal of this device stream is not uploaded".to_owned()
    } else {
        format!("{count} proposals of this device stream are not uploaded")
    };
    format!(
        "{what}, from entry {seq}: this node's role is read or removed, and the relay takes \
         entries only from a member that holds write or submit. Reading and other databases are \
         not affected. They are uploaded when the publisher grants this node write or submit \
         again."
    )
}
