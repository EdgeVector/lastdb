//! The steps of a move to Direct Sync that the daemon's loop and an embedded node share.
//!
//! The move is one atomic write of the transport marker. The next start runs Direct Sync,
//! whose first upload publishes the local databases.

use zeroize::Zeroizing;

use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::direct_r2;

/// What a move needs so that no data is lost: no other device of this account publishes
/// already, and every database this node owns is open for sync.
pub(crate) async fn ready(host: &Host) -> Result<(), String> {
    // A second device of an account cannot join what another one published.
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let taken = direct_r2::auto::has_restore_inventory(&seed).await?;
    host.cloud_sync.set_move_refused(taken);
    if taken {
        return Err("another device of this account already publishes with Direct Sync".into());
    }
    owned_all_open(host)
}

/// Write the transport marker, unless the node is about to stop.
pub(crate) fn commit(host: &Host) -> Result<(), String> {
    let _admitted = crate::prepare_stop::admit().ok_or("the node is about to stop")?;
    direct_r2::commit_move(host)
}

/// Every database this node owns is open and captures its writes: the first upload of each
/// one publishes what its store holds.
fn owned_all_open(host: &Host) -> Result<(), String> {
    for row in &host.owned.rows() {
        if !matches!(row.read_key, ReadKey::Derived) {
            continue;
        }
        let open = host.databases.find(&row.id).and_then(Result::ok);
        if !open.is_some_and(|database| {
            host.databases.is_serving(&database)
                && database.store.db_ops().native_runtime().captures_accepted()
        }) {
            return Err(format!("database {} is not open for sync", row.id));
        }
    }
    Ok(())
}
