//! Send the spool of a shared database this node owns, with the personal sender.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use super::{is_unborn_403, outgoing, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

type SendLocks = Mutex<HashMap<(PathBuf, String), Arc<tokio::sync::Mutex<()>>>>;

/// One send of the spool of a shared database runs at a time, by home and
/// database id. It does not wait for the personal database's turn.
fn owned_send_lock(home: &Path, database_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: LazyLock<SendLocks> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut locks = LOCKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        locks
            .entry((home.to_path_buf(), database_id.to_owned()))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

/// Send the spool of a shared database this node owns. The entries go into the
/// database's history first, then to the relay with the birth when the relay
/// lacks it. Nothing is sent, and nothing fails, while the spool is empty and the
/// birth is not known yet (a second device of the owner before its first pull).
pub(in crate::log_sync) async fn send_owned(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), String> {
    let lock = owned_send_lock(&host.home, database_id);
    let _send = lock.lock().await;
    if let Err(error) = crate::log_sync::owned_capture::fold_committed_for(host, database_id) {
        // The batch is taken from the spool below, and the send stops there when
        // the history still cannot take it.
        tracing::warn!(
            target: "lastdbd::log_sync",
            id = %database_id,
            %error,
            "the history of a shared database is behind its store"
        );
    }
    let target = match SyncDatabase::owned(host, database_id) {
        Ok(target) => target,
        Err(error) => {
            let idle =
                crate::log_sync::materialize::store_for(host, database_id).is_some_and(|store| {
                    let status = store.db_ops().native_runtime().accepted_status();
                    status.head == status.acked
                });
            return if idle { Ok(()) } else { Err(error) };
        }
    };
    let ctx = Ctx {
        host,
        target: Arc::new(target),
    };
    if !ctx.runtime.captures_accepted() {
        let error = "this shared database does not capture its writes".to_owned();
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    if ctx.runtime.accepted_status().snapshot_required {
        // A shared database captures from its creation, so its spool never needs
        // a first snapshot. One that does was written before it captured.
        let error = "this shared database holds writes from before it signed them in the \
                     commit; copy its records to a new database"
            .to_owned();
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    let streams = match client.streams(database_id, &ctx.node_hex).await {
        Ok(streams) => streams,
        // The relay knows the database once it holds the birth, which goes up
        // with the first batch.
        Err(error) if is_unborn_403(&error) => Vec::new(),
        Err(error) => {
            outgoing::record_streams_error(&ctx, &error);
            return Err(error);
        }
    };
    let sent = outgoing::run(&ctx, client, &streams).await;
    let acked = ctx.runtime.accepted_status().acked;
    if let Err(error) = crate::log_sync::owned_capture::note_uploaded(host, database_id, acked) {
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "the upload count of a shared database was not kept");
    }
    sent
}
