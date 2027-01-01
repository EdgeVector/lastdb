//! The store side of Direct Sync: what a database sends, applies and publishes.
//!
//! Every device of one owner signs its own stream under the one node key. The same code runs
//! for each database of the node, and what a node may do comes from the creation and the
//! grants (`permission`):
//!
//! - [`outgoing`] takes the signed entries and sealed files from the spool of accepted writes
//!   (sealed and signed when each write commits) and retires them when they are published.
//! - [`incoming`] applies the entries of the other devices' streams from the head row of each,
//!   with the stamp that the store keeps beside each record. The head rows live in the store,
//!   so a snapshot carries them, and a restart replays nothing.
//! - [`direct_snapshot`] takes and installs snapshots.
//!
//! Every store keeps, as rows beside the head rows, what verifying later entries and deciding
//! proposals needs (`cited`).

mod apply;
mod apply_schema;
use super::record_files as files;
use crate::accepted_body as body;
pub(in crate::log_sync) mod cited;
mod database;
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
pub(in crate::log_sync) use engine::{turn_lock, TurnOutcome};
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
pub(super) mod hold;
pub(crate) use attachment_read::{read_attachment, ExportStream};
mod attachment_restore;
mod file_store;
pub(in crate::log_sync) mod incoming;
mod incoming_kinds;
mod outgoing;
pub(in crate::log_sync) use outgoing::direct::put_waiting_files;
mod permission;
mod restore;
mod shared_send;
mod snapshot_due;
mod snapshot_known;
mod snapshot_manifest;
mod snapshot_slot;
mod snapshot_state;
mod verify;
mod versions;

pub use account::account_databases;
pub(crate) use permission::{held, write_path, WritePath};
pub(crate) use snapshot_known::known as known_snapshot;
pub(crate) use snapshot_state::{
    request as request_snapshot, status as snapshot_status, NOT_ADMITTED as SNAPSHOT_NOT_ADMITTED,
};

use std::sync::Arc;

use crate::host::cloud_sync::is_payment_refusal;
use crate::host::Host;
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{EntryId, StreamHead};

use super::direct_r2::reader::history::Log;

/// Node services used for one sync turn, paired with the database selected by its caller.
pub(in crate::log_sync) struct Ctx<'a> {
    pub(in crate::log_sync) host: &'a Host,
    pub(in crate::log_sync) target: Arc<SyncDatabase>,
    /// The log that this turn applies. `None` in a turn that reads none.
    pub(in crate::log_sync) log: Option<Log<'a>>,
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

pub(super) fn forbidden_answer(error: &str) -> Option<relay_protocol::ErrorAnswer> {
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

pub(super) const RETIRED_MESSAGE: &str =
    "This cloud database was retired. Local data remains, but this ID cannot sync again.";

pub(super) fn normalize_error(error: &str) -> String {
    if error.contains(crate::cloud::PAYMENT_FAILED_MESSAGE) {
        crate::cloud::PAYMENT_FAILED_MESSAGE.to_owned()
    } else if is_payment_refusal(error) {
        crate::cloud::PAYMENT_REQUIRED_MESSAGE.to_owned()
    } else if retired_answer(error) {
        RETIRED_MESSAGE.to_owned()
    } else {
        error.to_owned()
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

/// Whether the store of the registered database `id` is open to requests and holds its creation.
pub(crate) async fn holds_creation(host: &Host, id: &str) -> bool {
    match host.databases.find(id) {
        Some(Ok(database)) => matches!(cited::creation(&database.store).await, Ok(Some(_))),
        _ => false,
    }
}
