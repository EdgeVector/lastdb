//! The status of a write that waits, on any database of this node.

use lastdb_api::{DatabaseWriteStatusRequest, DatabasesStatusReply, Error, PendingWriteState};

use super::app_api::mutation_id;
use super::reply::HostError;
use crate::host::Host;

/// `POST /api/v1/databases/{id}/write/status`: what became of a write that waits for a node
/// that may decide it, on any database of this node. `pending`: not decided, or the
/// decision has not arrived. `published` and `not_accepted` are final. `unknown`: this node
/// signed no pending write under that id (a write it applied itself does not wait, and has
/// no status).
pub(super) async fn write_status(
    body: DatabaseWriteStatusRequest,
    selector: &str,
    host: &Host,
) -> Result<DatabasesStatusReply, Error> {
    let Some(id) = mutation_id(&body.mutation_id) else {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "invalid write status request",
        )
        .into());
    };
    let target = super::app_api::target(Some(selector), host)?;
    if let Some(Ok(database)) = host.databases.find(&target.id) {
        if database.note_read() {
            crate::log_sync::wake_for_read();
        }
    }
    let status = crate::log_sync::write_status(host, &target.id, &id)
        .await
        .map_err(|_| HostError::new(lastdb_api::ErrorCode::Busy, "write status is unavailable"))?;
    Ok(DatabasesStatusReply {
        ok: lastdb_api::tags::ConstTrue,
        mutation_id: body.mutation_id,
        status: match status {
            "published" => PendingWriteState::Published,
            "not_accepted" => PendingWriteState::NotAccepted,
            "unknown" => PendingWriteState::NoSuchWrite,
            _ => PendingWriteState::Pending,
        },
    })
}
