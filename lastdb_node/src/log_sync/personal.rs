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
//! These steps make up the engine ([`engine`]), which runs for the store, database id and
//! grant source that a `SyncDatabase` names, so one instance runs for each database.
//!
//! A shared database this node owns runs the same turn ([`owned_turn`]): its store signs
//! each write in the commit, the receiver reads the other owner devices and the proposal
//! streams of the members, and the inbox decides each proposal (`incorporate`). Its owner
//! devices publish the one snapshot of the database and sweep, as the personal database's
//! devices do; the snapshot covers every stream, the members' too.
//!
//! A shared database this node received is a replica ([`member_turn`]): the
//! same reader applies the owner's entries to the replica store, with the read
//! key of the invitation. Only the owner's entries count. The replica's spool
//! holds the proposals this member signs. Both keep, as rows beside the head rows,
//! what verifying later entries and deciding proposals needs (`cited`). A store of a
//! shared database that reads behind what the relay kept after a snapshot takes the
//! owner's snapshot when the node starts, and keeps its own stream ([`catch_up`]).
//!
//! A new device and a restore are the same operation as an ordinary turn: the
//! recovery phrase gives the node key, the personal database id and the read
//! key, and the first turn reads every stream from its first entry. The relay
//! refuses to list the streams of a database whose birth it does not hold. For
//! the personal database that is an owner who has not written anywhere yet,
//! and it is not an error for a device that has never uploaded.

mod apply;
mod apply_schema;
mod catch_up;
use crate::accepted_body as body;
pub(super) mod cited;
mod database;
use database::SyncDatabase;
mod engine;
use engine::list_streams;
mod incoming;
mod incoming_kinds;
mod member_birth;
mod member_streams;
mod outgoing;
mod owned_turn;
mod permission;
mod reclaim;
mod reclaim_count;
mod reclaim_state;
mod reclaim_view;
mod shared_send;
mod snapshot;
mod snapshot_entry;
mod snapshot_known;
mod snapshot_lane;
mod snapshot_manifest;
mod snapshot_restore;
mod snapshot_state;
mod snapshot_upload;
mod startup;
mod verify;

pub(super) use catch_up::{abandon_join, prepare_join, Asked};
pub(super) use owned_turn::owned_turn;
pub(crate) use reclaim_state::last as last_reclaim;
pub(crate) use snapshot_known::known as known_snapshot;
pub(super) use snapshot_lane::stop as stop_snapshot_lane;
pub use snapshot_restore::{install_newest_snapshot, SnapshotBase};
pub(crate) use snapshot_state::{
    reclaim_status, request as request_snapshot, request_reclaim, status as snapshot_status,
};
pub(super) use startup::{catch_up_at_start, start_joined};

use std::sync::Arc;

use super::record_files as files;
use super::relay::RelayClient;
use crate::host::cloud_sync::is_payment_refusal;
use crate::host::Host;
use crate::registered_share::RegisteredShare;
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{EntryHash, StreamHead};

/// Node services used for one sync turn, paired with the database selected by its caller.
pub(super) struct Ctx<'a> {
    pub(in crate::log_sync) host: &'a Host,
    pub(in crate::log_sync) target: Arc<SyncDatabase>,
}

impl std::ops::Deref for Ctx<'_> {
    type Target = SyncDatabase;
    fn deref(&self) -> &Self::Target {
        &self.target
    }
}

impl<'a> Ctx<'a> {
    /// The default database of `host`: the one the recovery phrase names.
    pub(super) async fn default_database(host: &'a Host) -> Result<Self, String> {
        Ok(Self {
            host,
            target: default_target(host).await?,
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

/// The default database of `host`, with the birth this node holds of it.
async fn default_target(host: &Host) -> Result<Arc<SyncDatabase>, String> {
    let database = host.databases.default()?;
    let birth = database::held_birth(host, &database)
        .await?
        .ok_or("the default database does not sign its writes on this node")?;
    Ok(Arc::new(SyncDatabase::of(host, &database, birth)?))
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
/// the turn, if any. The turn is the engine's turn (`engine::turn_of`) over the
/// personal store.
pub(super) async fn turn(host: &Arc<Host>, client: &RelayClient) -> Option<String> {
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
    let target = default_target(host).await?;
    let lock = engine::turn_lock(&host.home, &target.database_id);
    let _turn = lock.lock().await;
    // The store keeps its birth as every store does: its row and the head row of the birth
    // stream.
    cited::keep_birth(&target.store, &target.birth_entry).await?;
    // A database with a catch-up mark runs no turn, but for the last step of the catch-up.
    let ctx = Ctx {
        host,
        target: Arc::clone(&target),
    };
    if !catch_up::in_turn(&ctx, client).await? {
        return Ok(());
    }
    // A device that reads behind what the relay kept leaves the mark and the node restarts in
    // place: its start takes the newest snapshot and keeps this device's own stream.
    let turned = Box::pin(engine::turn_of(host, client, target)).await;
    if turned.as_ref().is_err_and(|error| catch_up::behind(error)) {
        catch_up::note_behind(host, &ctx.database_id);
    }
    turned
}

/// Only the send step of a turn: list the streams and send what the spool holds. It does not
/// read the other devices' streams, sweep the relay or freeze a snapshot. A drain before a stop
/// calls it, and it waits for a turn that is running.
pub(super) async fn send_spool(host: &Host, client: &RelayClient) -> Result<(), String> {
    let target = default_target(host).await?;
    let lock = engine::turn_lock(&host.home, &target.database_id);
    let _turn = lock.lock().await;
    engine::send_spool_of(host, client, target).await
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
    let Ok(store) = host.default_store() else {
        return false;
    };
    let runtime = store.db_ops().native_runtime();
    engine::pending_of(&host.home, &runtime, host.owned.default_id())
}

/// True while a snapshot request or a sweep of the shared database `database_id` this node
/// owns waits for the sync loop.
pub(super) fn owned_requests_pending(host: &Host, database_id: &str) -> bool {
    engine::requests_pending(&host.home, database_id)
}

/// One turn of a shared database this node received: learn its birth once, then run the
/// engine's turn over the replica: apply what the owner's streams hold that the replica does
/// not, and send the proposals in its spool. `Ok(false)` before the birth is on the relay.
pub(super) async fn member_turn(
    host: &Arc<Host>,
    client: &RelayClient,
    share: &RegisteredShare,
) -> Result<bool, String> {
    let lock = engine::turn_lock(&host.home, share.id.as_str());
    let _turn = lock.lock().await;
    let database = host
        .databases
        .get(share.id.as_str())
        .ok_or("this database is not open on this node")?;
    let publisher = share.publisher.as_str();
    let learned =
        member_birth::learn(&database.store, client, share.id.as_str(), publisher).await?;
    let Some(birth) = learned else {
        return Ok(false);
    };
    let target = Arc::new(SyncDatabase::of(host, &database, birth)?);
    let ctx = Ctx {
        host,
        target: Arc::clone(&target),
    };
    if !catch_up::in_turn(&ctx, client).await? {
        return Ok(true);
    }
    drop(ctx);
    match Box::pin(engine::turn_of(host, client, target)).await {
        Ok(()) => Ok(true),
        Err(error) => {
            if catch_up::behind(&error) {
                catch_up::note_behind(host, share.id.as_str());
            }
            Err(error)
        }
    }
}

/// What the replica of a received database says: whether it holds the birth, and
/// the role the grants give this node's key.
pub(crate) struct MemberState {
    pub(crate) ready: bool,
    pub(crate) role: Option<mutation_log::Role>,
}

/// The state of the replica of `share`, from its rows.
pub(crate) async fn member_state(host: &Host, share: &RegisteredShare) -> MemberState {
    let Ok(store) = crate::registered_share::receiver_store(host, &share.id) else {
        return MemberState {
            ready: false,
            role: None,
        };
    };
    let node = mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes());
    MemberState {
        ready: matches!(cited::birth(&store).await, Ok(Some(_))),
        role: permission::role_in(&store, &node).await.ok().flatten(),
    }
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
    let ctx = Ctx::default_database(host).await?;
    if let Some(base) = base {
        snapshot_restore::adopt(&ctx, base, None).await?;
    }
    let client = RelayClient::for_host(host, relay_url)?;
    let (_, applied) = incoming::receive(&ctx, &client, false)
        .await
        .map_err(|error| {
            if is_unborn_403(&error) {
                "the relay holds no personal database for this recovery phrase".to_owned()
            } else {
                error
            }
        })?;
    let applied = applied?;
    Ok(RestoreReport {
        database_id: ctx.database_id.clone(),
        replayed: applied.entries,
        through: applied.through,
        devices: applied.streams,
    })
}
