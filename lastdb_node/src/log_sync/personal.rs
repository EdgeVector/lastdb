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
//! These steps make up the engine ([`engine`]), which runs for the store and database id that
//! a `SyncDatabase` names. Every database of the node runs the one turn ([`turn`]), built
//! from its entry in the table of the node: the database the recovery phrase names, a
//! database this node made or joined as an owner, and one a link gave. What the turn does
//! comes from the birth and the grants. An owner device reads the other owner devices and
//! the proposal streams of the members, decides each proposal (`incorporate`), publishes the
//! one snapshot of the database and sweeps. Any other device applies the owner's entries and
//! sends the proposals in its spool. Every store keeps, as rows beside the head rows, what
//! verifying later entries and deciding proposals needs (`cited`). A store that reads behind
//! what the relay kept after a snapshot takes the newest snapshot when the node starts, and
//! keeps its own stream ([`catch_up`]).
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
mod turn;
mod verify;

pub(super) use catch_up::{abandon_join, prepare_join, Asked};
pub(crate) use permission::{held, write_path, WritePath};
pub(crate) use reclaim_state::last as last_reclaim;
pub(crate) use snapshot_known::known as known_snapshot;
pub(super) use snapshot_lane::stop as stop_snapshot_lane;
pub use snapshot_restore::{install_newest_snapshot, SnapshotBase};
pub(crate) use snapshot_state::{
    reclaim_status, request as request_snapshot, request_reclaim, status as snapshot_status,
    NOT_ADMITTED as SNAPSHOT_NOT_ADMITTED,
};
pub(super) use startup::{catch_up_at_start, start_joined};
pub(super) use turn::{pending, send_spool, turn, waits_for_first_snapshot};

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
