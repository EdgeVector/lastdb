//! The sync engine of one database, whichever database it is.
//!
//! The engine runs the personal database's machinery for the store, database id and grant
//! source that a [`SyncDatabase`] names: the spool reader and sender (`outgoing`), the
//! receiver that reads on from each stream's head row and applies with per-part stamps
//! (`incoming`), and, for a database that takes them (the personal database, and a shared
//! database on an owner device), snapshot and reclaim. It holds no
//! state of its own beyond one turn lock for each home and database id, so one instance can
//! run for each database.
//!
//! Every database runs [`turn_of`]: the personal database (`personal::turn`), each shared
//! database this node owns (`owned_turn`) and each one it received (`member_turn`). A
//! shared database reads its grants from the store's signed-log rows. On an owner device the
//! turn also decides the proposals its inbox holds and renews the grants that are due, after
//! the read and before the send, so the decisions go up in the same turn, and then sweeps and
//! publishes the database's snapshot as the personal database does.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use fold_db::storage::disk_pack::PackRuntime;

use super::database::{GrantSource, Role};
use super::{
    catch_up, incoming, is_unborn_403, normalize_error, outgoing, reclaim, shared_send, snapshot,
    snapshot_lane, snapshot_state, Ctx, SyncDatabase,
};
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

type TurnLocks = Mutex<HashMap<(PathBuf, String), Arc<tokio::sync::Mutex<()>>>>;

/// One turn, or one send of the spool, of a database runs at a time, by home and database id.
/// A turn of one database does not wait for a turn of another.
pub(super) fn turn_lock(home: &Path, database_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: LazyLock<TurnLocks> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut locks = LOCKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        locks
            .entry((home.to_path_buf(), database_id.to_owned()))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

/// One sync turn of `target`: list the streams, send what is in the spool, apply what the
/// other streams hold, and, for a database that takes them, sweep the relay and freeze a
/// snapshot. The caller holds the turn lock of the database.
pub(super) async fn turn_of(
    host: &Arc<Host>,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
) -> Result<(), String> {
    let ctx = Ctx { host, target };
    if !ctx.runtime.captures_accepted() {
        let error = capture_off(&ctx);
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    let (streams, read) = match ctx.grants {
        GrantSource::OwnerOnly => {
            let streams = match list_streams(&ctx, client).await {
                Ok(streams) => streams.unwrap_or_default(),
                Err(error) => {
                    outgoing::record_streams_error(&ctx, &error);
                    return Err(error);
                }
            };
            first_snapshot(&ctx, client).await?;
            let read = incoming::run(&ctx, client, &streams, false).await;
            (streams, read)
        }
        GrantSource::StoreRows => {
            first_snapshot(&ctx, client).await?;
            match shared_read(&ctx, client).await {
                Ok(read) => read,
                Err(error) => {
                    outgoing::record_streams_error(&ctx, &error);
                    return Err(error);
                }
            }
        }
    };
    // Read the other streams and send this device's spool; neither side's error stops the
    // other, and a clean read never clears a failed or blocked upload.
    match &read {
        Ok(applied) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                Some(applied.tip),
                None,
                outgoing::owned(&ctx),
            );
        }
        Err(err) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                None,
                Some(normalize_error(err)),
                outgoing::owned(&ctx),
            );
        }
    }
    // A shared database that reads behind what the relay kept sends nothing more: the next
    // start replaces its store (`catch_up`), and the restored store holds this device's spool
    // and sends it.
    if let (GrantSource::StoreRows, Err(error)) = (ctx.grants, &read) {
        if catch_up::behind(error) {
            return Err(error.clone());
        }
    }
    // An owner device decides the proposals it holds and renews the grants that are due, so
    // the entries go up with this turn's send.
    let moderated = if ctx.role == Role::Owner && read.is_ok() {
        crate::log_sync::incorporate::moderate(&ctx, &streams).await
    } else {
        Ok(())
    };
    let sent = if ctx.role == Role::Member {
        shared_send::member(&ctx, client, &streams).await
    } else {
        outgoing::run(&ctx, client, &streams).await
    };
    // A sweep that is due or asked for runs after the send step: the relay then drops every
    // stored file that the newest snapshot and the entries after it do not name.
    let swept = if ctx.snapshots && sent.is_ok() {
        reclaim::run(&ctx, client, &streams).await
    } else {
        Ok(())
    };
    // A snapshot is frozen only after a clean turn: the spool is on the relay and the streams
    // are applied, so the cut holds exactly what the relay holds. Its upload then goes on in
    // the snapshot lane, and the next turns send and read as usual.
    let snapped = if ctx.snapshots && sent.is_ok() && read.is_ok() {
        snapshot::run(&ctx, client, host).await
    } else {
        Ok(())
    };
    read.map(|_| ())
        .and(moderated)
        .and(sent)
        .and(swept)
        .and(snapped)
}

/// A home that held data before it began to capture its writes names its first snapshot
/// before anything else goes up: until it does, the spool is not read for upload.
async fn first_snapshot(ctx: &Ctx<'_>, client: &RelayClient) -> Result<(), String> {
    if !ctx.runtime.accepted_status().snapshot_required {
        return Ok(());
    }
    let first = if ctx.snapshots {
        snapshot::run_first(ctx, client).await
    } else {
        Err(NO_FIRST_SNAPSHOT.to_owned())
    };
    if let Err(error) = &first {
        outgoing::record_pre_send_error(ctx, error);
    }
    first
}

/// The read of a shared database: the owner's streams and the members' proposal streams,
/// and the listing the send step uses. A relay that does not hold the birth yet answers
/// `HTTP 403` to the owner's first device, whose first send puts the birth up: that is an
/// empty relay, not an error.
async fn shared_read(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<(Vec<RelayStream>, Result<incoming::Applied, String>), String> {
    match incoming::run_shared(ctx, client, false).await {
        Ok((applied, streams)) => Ok((streams, Ok(applied))),
        Err(error) if ctx.role == Role::Owner && is_unborn_403(&error) => {
            Ok((Vec::new(), Ok(incoming::Applied::default())))
        }
        Err(error) => {
            // The send step still runs on what the relay holds of the owner's streams and
            // this device's own.
            let mut streams = client.streams(&ctx.database_id, &ctx.publisher_hex).await?;
            if ctx.node_hex != ctx.publisher_hex {
                streams.extend(client.streams(&ctx.database_id, &ctx.node_hex).await?);
            }
            Ok((streams, Err(error)))
        }
    }
}

/// Only the send step of a turn of `target`: list the streams and send what the spool holds.
/// It does not read the other streams, sweep the relay or freeze a snapshot. The caller holds
/// the turn lock of the database.
pub(super) async fn send_spool_of(
    host: &Host,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
) -> Result<(), String> {
    let ctx = Ctx { host, target };
    if !ctx.runtime.captures_accepted() {
        let error = capture_off(&ctx);
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    if ctx.runtime.accepted_status().snapshot_required {
        // A home that held data before it began to capture names its first snapshot before the
        // spool is read for upload. That is not part of the send step.
        let error = "the first snapshot is not named yet, so the spool is not read for upload";
        outgoing::record_pre_send_error(&ctx, error);
        return Err(error.to_owned());
    }
    let streams = match list_streams(&ctx, client).await {
        Ok(streams) => streams.unwrap_or_default(),
        Err(error) => {
            outgoing::record_streams_error(&ctx, &error);
            return Err(error);
        }
    };
    outgoing::run(&ctx, client, &streams).await
}

/// True while the spool of the database `database_id` in `home`, a snapshot request, or a
/// sweep holds work for the sync loop. `runtime` is the spool of its store; `snapshots` says
/// whether the database takes snapshots and sweeps.
pub(super) fn pending_of(
    home: &Path,
    runtime: &PackRuntime,
    database_id: &str,
    snapshots: bool,
) -> bool {
    let status = runtime.accepted_status();
    status.head > status.acked
        || status.snapshot_required
        || (snapshots && requests_pending(home, database_id))
}

/// True while a snapshot request or a sweep of the database `database_id` in `home` waits for
/// the sync loop. A request or sweep that waits behind a running snapshot does not wake the
/// loop: it would spin until the upload ends. The end of the lane is the next turn.
pub(super) fn requests_pending(home: &Path, database_id: &str) -> bool {
    !snapshot_lane::busy_for(&home.join("log-sync").join(database_id))
        && (snapshot_state::requested(home, database_id) || reclaim::pending(home, database_id))
}

/// A database that takes no snapshots cannot name a first one for writes made before it
/// captured them.
const NO_FIRST_SNAPSHOT: &str = "this shared database holds writes from before it signed them \
                                 in the commit; copy its records to a new database";

fn capture_off(ctx: &Ctx<'_>) -> String {
    if ctx.role == Role::Personal {
        "local capture is off: the node must restart with a relay configured".to_owned()
    } else {
        "this shared database does not capture its writes".to_owned()
    }
}

/// The streams of the database on the relay. `None` when the relay does not know the
/// database yet, which is the state of an owner who has not written anywhere. A payment
/// refusal or a home that already holds stream heads must not treat `HTTP 403` as an empty
/// relay.
pub(super) async fn list_streams(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<Option<Vec<RelayStream>>, String> {
    match client.streams(&ctx.database_id, &ctx.node_hex).await {
        Ok(streams) => Ok(Some(streams)),
        Err(error) => {
            if is_unborn_403(&error) && !has_any_stream_head(ctx).await? {
                Ok(None)
            } else {
                Err(error)
            }
        }
    }
}

async fn has_any_stream_head(ctx: &Ctx<'_>) -> Result<bool, String> {
    ctx.store
        .mutation_manager()
        .has_any_replay_stream_head()
        .await
        .map_err(|error| format!("the stream heads could not be checked: {error}"))
}
