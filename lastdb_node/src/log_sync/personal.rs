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
mod verify;

use owned_turn::owned_start;
pub(super) use owned_turn::owned_turn;
pub(crate) use reclaim_state::last as last_reclaim;
pub(crate) use snapshot_known::known as known_snapshot;
pub(super) use snapshot_lane::stop as stop_snapshot_lane;
pub use snapshot_restore::{install_newest_snapshot, SnapshotBase};
pub(crate) use snapshot_state::{
    reclaim_status, request as request_snapshot, request_reclaim, status as snapshot_status,
};

use std::sync::Arc;

use super::record_files as files;
use super::relay::RelayClient;
pub(super) use crate::database_birth::personal as birth_of;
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
    /// The personal database of `host`.
    pub(super) fn personal(host: &'a Host) -> Result<Self, String> {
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
    let target = Arc::new(SyncDatabase::personal(host)?);
    let lock = engine::turn_lock(&host.home, &target.database_id);
    let _turn = lock.lock().await;
    engine::turn_of(host, client, target).await
}

/// Only the send step of a turn: list the streams and send what the spool holds. It does not
/// read the other devices' streams, sweep the relay or freeze a snapshot. A drain before a stop
/// calls it, and it waits for a turn that is running.
pub(super) async fn send_spool(host: &Host, client: &RelayClient) -> Result<(), String> {
    let target = Arc::new(SyncDatabase::personal(host)?);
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
    let Ok(database_id) = host.owned.owner().map(|owner| owner.id) else {
        return false;
    };
    let runtime = host.db.db_ops().native_runtime();
    engine::pending_of(&host.home, &runtime, &database_id, true)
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
    let store = crate::registered_share::receiver_store(host, &share.id)
        .await
        .map_err(|error| error.to_string())?;
    let publisher = share.publisher.as_str();
    let Some(birth) = member_birth::learn(&store, client, share.id.as_str(), publisher).await?
    else {
        return Ok(false);
    };
    let target = Arc::new(SyncDatabase::member(host, share, store, birth)?);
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
                catch_up::note_behind(&host.home, share.id.as_str());
            }
            Err(error)
        }
    }
}

/// The startup step of a shared database this node received (`catch_up::start`), before the
/// node serves. Nothing runs before the replica holds the birth: its first turn learns it.
async fn member_start(
    host: &Arc<Host>,
    client: &RelayClient,
    share: &RegisteredShare,
    ask: &mut bool,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, share.id.as_str());
    let _turn = lock.lock().await;
    crate::registered_share::resume_install(&host.home, &share.id)
        .map_err(|error| error.to_string())?;
    let Ok(store) = crate::registered_share::receiver_store(host, &share.id).await else {
        return Ok(());
    };
    let Some(birth) = cited::birth(&store).await? else {
        return Ok(());
    };
    let target = Arc::new(SyncDatabase::member(host, share, store, birth)?);
    Box::pin(catch_up::start(
        host,
        client,
        target,
        catch_up::Place::Member(share),
        ask,
    ))
    .await
}

/// Catch up every shared database of this node that is behind what the relay kept: the ones
/// with a mark, and the ones the relay says are behind. The node calls it when it starts,
/// before it serves, so no request sees a store being replaced. A database that cannot catch
/// up now keeps its store and its mark, and the node serves it as it is.
pub(super) async fn catch_up_at_start(host: &Arc<Host>, client: &RelayClient) {
    let mut ask = true;
    let owned = crate::host::owned::registered_databases(&host.home)
        .into_iter()
        .filter(|database| database.kind == "shareable")
        .filter(|database| mutation_log::DatabaseId::from_hex(&database.id).is_ok());
    for database in owned {
        if let Err(error) = owned_start(host, client, &database.id, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "an owned shared database did not catch up at start");
        }
        catch_up::settle(&host.home, &database.id);
    }
    let shares = crate::registered_share::list(&host.home).unwrap_or_default();
    for share in shares {
        if !share.signed_log || mutation_log::DatabaseId::from_hex(share.id.as_str()).is_err() {
            continue;
        }
        if let Err(error) = member_start(host, client, &share, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %share.id.as_str(), %error, "a received database did not catch up at start");
        }
        catch_up::settle(&host.home, share.id.as_str());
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
    let Ok(store) = crate::registered_share::receiver_store(host, &share.id).await else {
        return MemberState {
            ready: false,
            role: None,
        };
    };
    let node = mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes());
    MemberState {
        ready: matches!(cited::birth(&store).await, Ok(Some(_))),
        role: cited::grant_book(&store).await.ok().and_then(|book| {
            book.state()
                .reader_role_at(&node, crate::log_sync::chain_grant::now_ms())
        }),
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
    let ctx = Ctx::personal(host)?;
    if let Some(base) = base {
        snapshot_restore::adopt(&ctx, base, None).await?;
    }
    let client = RelayClient::for_host(host, relay_url)?;
    let streams = list_streams(&ctx, &client)
        .await?
        .ok_or("the relay holds no personal database for this recovery phrase")?;
    let applied = incoming::run(&ctx, &client, &streams, false).await?;
    Ok(RestoreReport {
        database_id: ctx.database_id.clone(),
        replayed: applied.entries,
        through: applied.through,
        devices: applied.streams,
    })
}
