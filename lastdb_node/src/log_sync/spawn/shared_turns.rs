//! The receive turn of every shared database this node received.

use crate::host::Host;
use crate::registered_share;

use super::super::personal;
use super::super::relay::RelayClient;

/// Fill the replica of each received signed-log database from the relay, and keep
/// its download status. An error on one database stays soft: it is that
/// database's status, and the others still run.
pub(super) async fn receive_shares(host: &Host, client: &RelayClient) {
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
        match Box::pin(personal::member_turn(host, client, &share)).await {
            Ok(tip) => host.cloud_sync.record_download(id, tip, None, false),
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
