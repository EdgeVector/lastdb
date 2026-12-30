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
//! - [`sweep`] sweeps after a snapshot is named: the relay drops every stored file that the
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
//! comes from the creation and the grants. An owner device reads the other owner devices and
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
//! refuses to list the streams of a database whose creation it does not hold. For
//! the personal database that is an owner who has not written anywhere yet,
//! and it is not an error for a device that has never uploaded.

mod apply;
mod apply_schema;
mod catch_up;
use crate::accepted_body as body;
pub(in crate::log_sync) mod cited;
mod database;
mod drain;
pub(in crate::log_sync) use drain::drain;
#[allow(
    dead_code,
    reason = "direct R2 snapshot primitives await coordinator activation"
)]
pub(in crate::log_sync) mod direct_snapshot; // public reader + owner restore share this module
pub(in crate::log_sync) use database::held_creation;
pub(super) use database::upload_identity;
pub(in crate::log_sync) use database::SyncDatabase;
pub(super) mod direct_capture;
pub(super) mod direct_first_bundle;
pub(super) mod direct_turn;
mod engine;
pub(in crate::log_sync) use engine::turn_lock;
mod erase_database;
pub(super) mod hold;
pub(super) mod writer_fork;
use engine::list_streams;
mod account;
mod attachment_cache;
mod attachment_chunks;
mod attachment_index;
mod attachment_links;
mod attachment_missing;
mod attachment_name;
mod attachment_publish;
mod attachment_read;
mod attachment_repair;
pub(crate) use attachment_read::{read_attachment, ExportStream};
mod attachment_restore;
mod attachment_retirement;
mod file_store;
pub(in crate::log_sync) mod incoming;
mod incoming_kinds;
mod member_creation;
mod member_streams;
mod outgoing;
mod permission;
mod pull_streams;
mod recovery_inventory;
mod restore;
mod shared_send;
mod snapshot;
mod snapshot_disk_codec;
mod snapshot_due;
mod snapshot_entry;
mod snapshot_erase;
mod snapshot_fetch;
mod snapshot_known;
mod snapshot_lane;
mod snapshot_manifest;
mod snapshot_pending;
mod snapshot_receipt;
mod snapshot_restore;
mod snapshot_slot;
mod snapshot_staging;
mod snapshot_state;
mod snapshot_upload;
mod startup;
mod sweep;
mod sweep_count;
mod sweep_state;
mod sweep_verify;
mod sweep_view;
mod turn;
mod verify;
mod versions;

pub use account::account_databases;
pub(super) use catch_up::{abandon_join, behind, keep_unfinished, prepare_join, Asked};
pub(crate) use erase_database::erase_copy as erase_database_copy;
pub(crate) use permission::{held, write_path, WritePath};
pub use restore::{restore_databases, RestoreReport};
pub(crate) use snapshot_erase::request as request_snapshot_erasing;
pub(crate) use snapshot_known::known as known_snapshot;
pub(crate) use snapshot_lane::stop as stop_snapshot_lane;
pub(crate) use snapshot_lane::stop_for_home as stop_snapshot_lanes_for_home;
pub(crate) use sweep_state::last as last_sweep;
/// True while this database's snapshot upload lane is running.
#[cfg(feature = "embedded")]
pub(crate) fn snapshot_uploading(home: &std::path::Path, database_id: &str) -> bool {
    snapshot_lane::busy_for(&snapshot_lane::key_for(home, database_id))
}
pub use snapshot_restore::SnapshotBase;
pub(crate) use snapshot_state::{
    request as request_snapshot, request_sweep, status as snapshot_status, sweep_status,
    NOT_ADMITTED as SNAPSHOT_NOT_ADMITTED,
};
pub(super) use startup::{
    catch_up_at_start, pull_joined, settle_replacing_at_start, start_joined, JoinError,
};
pub(crate) use turn::pending;
pub(in crate::log_sync) use turn::TurnOutcome;
pub(super) use turn::{send_spool, turn, waits_for_first_snapshot};

use std::sync::Arc;

use super::record_files as files;
use crate::host::cloud_sync::is_payment_refusal;
use crate::host::Host;
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{EntryId, StreamHead};

/// Node services used for one sync turn, paired with the database selected by its caller.
pub(in crate::log_sync) struct Ctx<'a> {
    pub(in crate::log_sync) host: &'a Host,
    pub(in crate::log_sync) target: Arc<SyncDatabase>,
}

impl std::ops::Deref for Ctx<'_> {
    type Target = SyncDatabase;
    fn deref(&self) -> &Self::Target {
        &self.target
    }
}

impl Ctx<'_> {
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
        entry_id: EntryId::from_hex(&head.hash)
            .map_err(|_| "a stream head row holds a bad hash".to_owned())?,
        seq: head.seq,
        time: head.time_ms,
    })
}

pub(super) fn is_retired(error: &str) -> bool {
    forbidden_answer(error).is_some_and(|body| body.field == "retired")
}

pub(in crate::log_sync) fn is_unborn_403(error: &str) -> bool {
    forbidden_answer(error).is_some_and(|body| body.field != "retired")
}

fn forbidden_answer(error: &str) -> Option<relay_protocol::ErrorAnswer> {
    if is_payment_refusal(error) {
        return None;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<relay_protocol::ErrorAnswer>(&error[at..]).ok())
        .filter(|body| body.code == relay_protocol::ErrorCode::Forbidden)
}

/// A standalone attachment read or snapshot upload can be the first signal
/// between scheduled turns. Never attribute another owner's bill to this one.
fn note_billing_error(host: &Host, id: &str, owned: bool, error: &str) {
    if owned && is_payment_refusal(error) {
        host.cloud_sync
            .record_turn(id, Some(normalize_error(error)), true);
        super::wake::wake_loop(id);
    }
}

pub(super) fn normalize_error(error: &str) -> String {
    if error.contains(crate::cloud::PAYMENT_FAILED_MESSAGE) {
        crate::cloud::PAYMENT_FAILED_MESSAGE.to_owned()
    } else if is_payment_refusal(error) {
        crate::cloud::PAYMENT_REQUIRED_MESSAGE.to_owned()
    } else if retired_answer(error) {
        "This cloud database was retired. Local data remains, but this ID cannot sync again."
            .to_owned()
    } else {
        error.to_owned()
    }
}

pub(super) fn normalize_call(error: &crate::log_sync::relay::CallError) -> String {
    if error.is_payment() {
        if error.message.contains(crate::cloud::PAYMENT_FAILED_MESSAGE) {
            crate::cloud::PAYMENT_FAILED_MESSAGE.to_owned()
        } else {
            crate::cloud::PAYMENT_REQUIRED_MESSAGE.to_owned()
        }
    } else if error.is_retired() {
        "This cloud database was retired. Local data remains, but this ID cannot sync again."
            .to_owned()
    } else {
        error.message.clone()
    }
}

fn retired_answer(error: &str) -> bool {
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<relay_protocol::ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|body| {
            body.code == relay_protocol::ErrorCode::Forbidden && body.field == "retired"
        })
}

/// The same mark a running daemon leaves before it re-execs. The embedded
/// build then catches up in this process.
#[cfg(feature = "embedded")]
pub(crate) fn note_behind(host: &Host, database_id: &str) {
    catch_up::note_behind(host, database_id);
}

/// Whether the store of the registered database `id` is open to requests and holds its creation.
pub(crate) async fn holds_creation(host: &Host, id: &str) -> bool {
    match host.databases.find(id) {
        Some(Ok(database)) => matches!(cited::creation(&database.store).await, Ok(Some(_))),
        _ => false,
    }
}
