//! The personal database on the signed log.
//!
//! Every device of one owner signs its own stream under the one node key, and
//! the relay holds one stream for each device. A device does three things each
//! turn, and these use the machinery of the store:
//!
//! - [`outgoing`] sends the signed entries and sealed files from the spool of
//!   accepted writes (sealed and signed when each write commits) and retires them
//!   when the relay acknowledges.
//! - [`snapshot`] freezes a snapshot when one is due, and the snapshot lane uploads it while
//!   the turns above go on.
//! - [`reclaim`] sweeps after a snapshot is named: the relay drops every stored file that the
//!   newest snapshot and the entries after it do not name, so it holds what the store holds.
//! - [`incoming`] reads the other devices' streams from the head row of each,
//!   and applies every entry with the stamp that the store keeps beside each
//!   record. The head rows live in the store, so a snapshot carries them, and a
//!   restart replays nothing.
//!
//! A shared database this node owns sends its spool the same way
//! ([`send_owned`]): its store signs each write in the commit, and [`outgoing`]
//! sends the entries. It takes no snapshot and no sweep, and the entries of the
//! other streams come in through its signed history (`pull`).
//!
//! A new device and a restore are the same operation as an ordinary turn: the
//! recovery phrase gives the node key, the personal database id and the read
//! key, and the first turn reads every stream from its first entry. The relay
//! refuses to list the streams of a database whose birth it does not hold. For
//! the personal database that is an owner who has not written anywhere yet,
//! and it is not an error for a device that has never uploaded.

mod apply;
mod apply_schema;
use crate::accepted_body as body;
mod database;
use database::SyncDatabase;
mod incoming;
mod outgoing;
mod reclaim;
mod reclaim_count;
mod reclaim_state;
mod reclaim_view;
mod snapshot;
mod snapshot_entry;
mod snapshot_known;
mod snapshot_lane;
mod snapshot_manifest;
mod snapshot_restore;
mod snapshot_state;
mod snapshot_upload;
mod verify;

pub(crate) use reclaim_state::last as last_reclaim;
pub(crate) use snapshot_known::known as known_snapshot;
pub(super) use snapshot_lane::stop as stop_snapshot_lane;
pub use snapshot_restore::{install_newest_snapshot, SnapshotBase};
pub(crate) use snapshot_state::{
    reclaim_status, request as request_snapshot, request_reclaim, status as snapshot_status,
};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use super::record_files as files;
use super::relay::{RelayClient, StreamHead as RelayStream};
pub(super) use crate::database_birth::personal as birth_of;
use crate::host::cloud_sync::is_payment_refusal;
use crate::host::Host;
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{EntryHash, StreamHead};

/// One turn of the personal database, or one send of its spool, runs at a time.
static TURN: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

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

/// Node services used for one sync turn, paired with the database selected by its caller.
pub(super) struct Ctx<'a> {
    pub(super) host: &'a Host,
    pub(super) target: Arc<SyncDatabase>,
}

impl std::ops::Deref for Ctx<'_> {
    type Target = SyncDatabase;
    fn deref(&self) -> &Self::Target {
        &self.target
    }
}

impl<'a> Ctx<'a> {
    pub(super) fn open(host: &'a Host) -> Result<Self, String> {
        Ok(Self {
            host,
            target: Arc::new(SyncDatabase::personal(host)?),
        })
    }

    /// The head row of this device's own stream: the last entry the relay
    /// acknowledged. `None` before the first one.
    pub(super) async fn own_head(&self) -> Result<Option<ReplayStreamHead>, String> {
        let mut rows = self
            .store
            .mutation_manager()
            .replay_stream_heads(std::slice::from_ref(&self.own_stream))
            .await
            .map_err(|error| format!("the own stream head could not be read: {error}"))?;
        Ok(rows.pop().flatten())
    }
}

/// The head row as the chain check reads it.
pub(super) fn chain_head(head: &ReplayStreamHead) -> Result<StreamHead, String> {
    Ok(StreamHead {
        entry_hash: EntryHash::from_hex(&head.hash)
            .map_err(|_| "a stream head row holds a bad hash".to_owned())?,
        writer_seq: head.seq,
        lamport: head.order,
    })
}

/// One sync turn of the personal database: list the streams, send what is in
/// the spool, apply what the other devices wrote. The result is the error of
/// the turn, if any.
pub(super) async fn turn(host: &Arc<Host>, client: &RelayClient) -> Option<String> {
    let _turn = TURN.lock().await;
    match run_turn(host, client).await {
        Ok(()) => None,
        Err(error) if error.starts_with(snapshot_upload::TOO_LARGE) => {
            // The refusal was logged when the relay gave it. The first snapshot of a home
            // repeats it each turn while the spool waits, which is not logged again.
            tracing::debug!(target: "lastdbd::log_sync", %error, "personal database sync is waiting for its first snapshot");
            Some(error)
        }
        Err(error) => {
            tracing::warn!(target: "lastdbd::log_sync", %error, "personal database sync failed");
            Some(error)
        }
    }
}

async fn run_turn(host: &Arc<Host>, client: &RelayClient) -> Result<(), String> {
    let ctx = Ctx::open(host)?;
    sync_database(ctx, host, client).await
}

async fn sync_database(ctx: Ctx<'_>, host: &Arc<Host>, client: &RelayClient) -> Result<(), String> {
    if !ctx.runtime.captures_accepted() {
        let error =
            "local capture is off: the node must restart with a relay configured".to_owned();
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    let streams = match list_streams(&ctx, client).await {
        Ok(streams) => streams.unwrap_or_default(),
        Err(error) => {
            outgoing::record_streams_error(&ctx, &error);
            return Err(error);
        }
    };
    // A home that held data before it began to capture its writes names its first snapshot
    // before anything else goes up: until it does, the spool is not read for upload.
    if ctx.runtime.accepted_status().snapshot_required {
        if let Err(error) = snapshot::run_first(&ctx, client).await {
            outgoing::record_pre_send_error(&ctx, &error);
            return Err(error);
        }
    }
    // Read the other devices' streams and send this device's spool; neither side's error stops
    // the other, and a clean read never clears a failed or blocked upload.
    let read = incoming::run(&ctx, client, &streams).await;
    match &read {
        Ok(applied) => {
            ctx.host
                .cloud_sync
                .record_download(&ctx.database_id, Some(applied.tip), None, true);
        }
        Err(err) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                None,
                Some(normalize_error(err)),
                true,
            );
        }
    }
    let sent = outgoing::run(&ctx, client, &streams).await;
    // A sweep that is due or asked for runs after the send step: the relay then drops every
    // stored file that the newest snapshot and the entries after it do not name.
    let swept = if sent.is_ok() {
        reclaim::run(&ctx, client, &streams).await
    } else {
        Ok(())
    };
    // A snapshot is frozen only after a clean turn: the spool is on the relay and the streams
    // are applied, so the cut holds exactly what the relay holds. Its upload then goes on in
    // the snapshot lane, and the next turns send and read as usual.
    let snapped = if sent.is_ok() && read.is_ok() {
        snapshot::run(&ctx, client, host).await
    } else {
        Ok(())
    };
    read.map(|_| ()).and(sent).and(swept).and(snapped)
}

/// Only the send step of a turn: list the streams and send what the spool holds. It does not
/// read the other devices' streams, sweep the relay or freeze a snapshot. A drain before a stop
/// calls it, and it waits for a turn that is running.
pub(super) async fn send_spool(host: &Host, client: &RelayClient) -> Result<(), String> {
    let _turn = TURN.lock().await;
    let ctx = Ctx::open(host)?;
    if !ctx.runtime.captures_accepted() {
        let error =
            "local capture is off: the node must restart with a relay configured".to_owned();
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

/// Send the spool of a shared database this node owns. The entries go into the
/// database's history first, then to the relay with the birth when the relay
/// lacks it. Nothing is sent, and nothing fails, while the spool is empty and the
/// birth is not known yet (a second device of the owner before its first pull).
pub(super) async fn send_owned(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), String> {
    let lock = owned_send_lock(&host.home, database_id);
    let _send = lock.lock().await;
    if let Err(error) = super::owned_capture::fold_committed_for(host, database_id) {
        // The batch is taken from the spool below, and the send stops there when
        // the history still cannot take it.
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "the history of a shared database is behind its store");
    }
    let target = match SyncDatabase::owned(host, database_id) {
        Ok(target) => target,
        Err(error) => {
            let idle = super::materialize::store_for(host, database_id).is_some_and(|store| {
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
    outgoing::run(&ctx, client, &streams).await
}

/// The device streams of the owner on the relay. `None` when the relay does not
/// know the database yet, which is the state of an owner who has not written
/// anywhere. A payment refusal or a home that already holds stream heads must not
/// treat `HTTP 403` as an empty relay.
async fn list_streams(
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

pub(in crate::log_sync) fn is_unborn_403(error: &str) -> bool {
    if !error.contains("HTTP 403") || is_payment_refusal(error) {
        return false;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<serde_json::Value>(&error[at..]).ok())
        .is_some_and(|body| body["code"].as_str() == Some("forbidden"))
}

pub(super) fn normalize_error(error: &str) -> String {
    if is_payment_refusal(error) {
        crate::cloud::PAYMENT_REQUIRED_MESSAGE.to_owned()
    } else {
        error.to_owned()
    }
}

/// True while the spool, a snapshot request, or a sweep holds work for the sync loop.
pub(super) fn pending(host: &Host) -> bool {
    let status = host.db.db_ops().native_runtime().accepted_status();
    let Ok(database_id) = host.owned.owner().map(|owner| owner.id) else {
        return false;
    };
    status.head > status.acked
        || status.snapshot_required
        // A request or sweep that waits behind a running snapshot does not wake the loop: it
        // would spin until the upload ends. The end of the lane is the next turn.
        || (!snapshot_lane::busy_for(&host.home.join("log-sync").join(&database_id))
            && (snapshot_state::requested(&host.home, &database_id)
                || reclaim::pending(&host.home, &database_id)))
}

/// What a restore found.
pub struct RestoreReport {
    /// The id of the personal database.
    pub database_id: String,
    /// Entries applied to the restored home.
    pub replayed: u64,
    /// The highest sequence number among them.
    pub through: u64,
    /// Device streams that were read, not counting the stream of the birth.
    pub devices: usize,
}

/// Rebuild the personal database of `host` from the relay.
///
/// `host` is a fresh home made from the recovery phrase. It keeps the device id
/// that this call makes, and signs on that stream from then on. When `base` is
/// given, the files of the newest snapshot are already installed in the home:
/// the call gives the store its own author stream, checks that the store holds
/// exactly the stream positions that the snapshot entry names, and then reads
/// each stream after its position. With no base it reads every stream from the
/// first entry.
pub async fn restore_personal_database(
    host: &Host,
    relay_url: &str,
    base: Option<&SnapshotBase>,
) -> Result<RestoreReport, String> {
    let ctx = Ctx::open(host)?;
    if let Some(base) = base {
        snapshot_restore::adopt(&ctx, base).await?;
    }
    let client = RelayClient::for_host(host, relay_url)?;
    let streams = list_streams(&ctx, &client)
        .await?
        .ok_or("the relay holds no personal database for this recovery phrase")?;
    let applied = incoming::run(&ctx, &client, &streams).await?;
    Ok(RestoreReport {
        database_id: ctx.database_id.clone(),
        replayed: applied.entries,
        through: applied.through,
        devices: applied.streams,
    })
}
