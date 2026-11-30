//! The turn of every shared database this node received.

use std::sync::Arc;

use crate::host::Host;
use crate::registered_share;

use super::super::personal;
use super::super::relay::RelayClient;

/// Run the engine's turn over the replica of each received signed-log database: the
/// owner's entries come in and this member's proposals go up. The turn keeps the
/// database's download and upload status. An error on one database stays soft: it
/// is that database's status, and the others still run.
pub(super) async fn receive_shares(host: &Arc<Host>, client: &RelayClient) {
    let shares = match registered_share::list(&host.home) {
        Ok(shares) => shares,
        Err(err) => {
            tracing::warn!(target: "lastdbd::log_sync", %err, "received share list failed");
            return;
        }
    };
    for share in shares {
        if !share.signed_log || mutation_log::DatabaseId::from_hex(share.id.as_str()).is_err() {
            continue;
        }
        let id = share.id.as_str();
        // A database whose store is not open runs no turn: `/api/status` names it.
        if host.databases.get(id).is_none() {
            continue;
        }
        match Box::pin(personal::member_turn(host, client, &share)).await {
            Ok(true) => {}
            // The relay holds no birth this node may read yet.
            Ok(false) => host.cloud_sync.record_download(id, None, None, false),
            Err(err) => {
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %id,
                    %err,
                    "received database replica turn failed"
                );
                host.cloud_sync.record_download(id, None, Some(err), false);
            }
        }
    }
}
