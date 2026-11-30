//! Signed-log sync between this node and the relay.
//!
//! Every database runs the same engine (`personal`): its store signs each write
//! in the commit that stores it and keeps it in the spool, the sender sends the
//! spool, and the receiver reads every other stream it may read from the head
//! row of that stream and applies each entry with the stamps the store keeps for
//! each part of a record. Personal, owned shared and received shared databases
//! differ only in their grants:
//!
//! - The personal database has none. Every device of the owner signs its own
//!   stream with the one node key, and only that key counts.
//! - A shared database this node owns (`personal::owned_turn`) counts the
//!   grants and decisions its owner devices signed, which its store keeps as
//!   signed-log rows. An owner device also reads the proposal streams of the
//!   members a grant let propose, keeps each undecided proposal as an inbox row,
//!   and decides it (`incorporate`).
//! - A shared database this node received is a replica (`personal::member_turn`)
//!   of the owner's streams. A member signs only proposals, sealed to the owner,
//!   which go up from the replica's spool.
//!
//! Every payload is sealed before it is signed, so the relay cannot read it. The
//! relay is a mailbox that checks grants but never decides what counts.

pub(crate) mod birth {
    pub(crate) use crate::database_birth::mint;
}
mod blob_transfer;
mod chain_author;
pub(crate) mod chain_error;
pub(crate) mod chain_grant;
pub(crate) mod chain_read;
mod chain_renewal;
mod device {
    pub(super) use crate::device_identity::device_id;
}
mod incorporate;
mod incorporate_publish;
mod personal;
mod proposal;
mod publish_state;
mod record_files;
mod relay;
mod send;
mod spawn;
mod stream_reader;
pub(crate) mod usage;
mod wake;

use std::path::Path;
use std::sync::Arc;

use cloud_backup_protocol::Digest;
use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;

pub use crate::cloud::{explicit_relay_url, relay_base_url};
use crate::host::owned::ResolvedStore;
pub use personal::{
    install_newest_snapshot, restore_personal_database, RestoreReport, SnapshotBase,
};
pub(crate) use personal::{
    known_snapshot, last_reclaim, member_state, reclaim_status, request_reclaim, request_snapshot,
    snapshot_status,
};
pub(crate) use proposal::{
    status as share_write_status, submit as submit_share_write, ContributionError,
};
pub use relay::hung_relay_must_timeout;

/// Send the spool of the personal database to the relay, and do nothing else of a sync turn.
/// `Err` when cloud sync is not connected, or when the send did not finish.
pub(crate) async fn send_spool(host: &crate::host::Host) -> Result<(), String> {
    let base = relay_base_url(&host.home).ok_or("cloud sync is not connected")?;
    let client = relay::RelayClient::for_host(host, &base)?;
    personal::send_spool(host, &client).await
}
/// Before the host boots: move the personal store's installed snapshot in, when an earlier
/// start of this home marked that move as begun (`personal::catch_up`). Nothing happens otherwise.
pub fn move_personal_snapshot_in(home: &Path) -> Result<(), String> {
    personal::move_personal_snapshot_in(home)
}

/// The startup step of every database: one that is behind what the relay kept takes the
/// newest snapshot and keeps its own stream (`personal::catch_up`). The daemon calls it after
/// the host boots and before it serves. Nothing runs without a relay.
pub async fn catch_up_at_start(host: &Arc<crate::host::Host>) {
    let Some(base) = relay_base_url(&host.home) else {
        return;
    };
    match relay::RelayClient::for_host(host, &base) {
        Ok(client) => personal::catch_up_at_start(host, &client).await,
        Err(error) => {
            tracing::warn!(target: "lastdbd::log_sync", %error, "the catch-up at start has no relay client");
        }
    }
}
pub use spawn::spawn;
pub use wake::request_wake;
pub(crate) use wake::wake_loop;

/// An owned database that a write names.
pub(crate) struct WriteTarget {
    /// Its 64-hex id.
    pub(crate) id: String,
    /// True for the personal database, whose entries are sealed.
    pub(crate) personal: bool,
}

/// The owned database a write names by id or by name, or the personal database
/// when it names none. `None` for a database this node does not own.
pub(crate) fn write_target(
    host: &crate::host::Host,
    selector: Option<&str>,
) -> Option<WriteTarget> {
    let owner = host.owned.owner().ok()?;
    if selector.is_none_or(|name| name == owner.id || owner.name.as_deref() == Some(name)) {
        return Some(WriteTarget {
            id: owner.id,
            personal: true,
        });
    }
    let selector = selector?;
    host.owned
        .owned_entries()
        .ok()?
        .into_iter()
        .find(|entry| entry.id == selector || entry.name.as_deref() == Some(selector))
        .map(|entry| WriteTarget {
            id: entry.id,
            personal: false,
        })
}

/// Catalog identity digest for a declared schema.
pub(crate) fn schema_id(schema: &Schema) -> Result<Digest, String> {
    let id = schema
        .identity_hash
        .as_deref()
        .ok_or("declared schema has no catalog identity")?;
    let portable = schema_types::PortableSchemaId::from_catalog(id, schema.to_wire())?;
    Digest::try_from(portable.as_str().to_owned()).map_err(|e| e.to_string())
}

/// How far this node's cloud enrollment has got, as the share routes see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloudState {
    /// No cloud credentials on disk.
    NoAccount,
    /// Ready for signed-log sync when a relay URL is configured.
    Enrolled,
}

pub(crate) fn database_cloud_state(home: &Path, _database_id: &str) -> CloudState {
    if !crate::host::has_cloud_credentials(home) {
        return CloudState::NoAccount;
    }
    // Saved credentials count as enrolled; this check does not ask the
    // account service.
    CloudState::Enrolled
}

pub(crate) fn wait_for_enrollment(host: &crate::host::Host, database_id: &str) -> CloudState {
    database_cloud_state(&host.home, database_id)
}

/// Record the pending count for a received database whose replica the caller opened: the
/// proposals in its spool that the relay has not acknowledged.
pub(crate) fn note_receiver(database_id: &str, replica: &FoldDB) {
    let status = replica.db_ops().native_runtime().accepted_status();
    publish_state::note_pending(database_id, status.head.saturating_sub(status.acked));
}

pub(crate) fn publish_row(database_id: &str, signed_log: bool) -> serde_json::Value {
    publish_state::row(database_id, signed_log)
}

/// The store of `database_id`: the personal store or a database this node owns.
pub(crate) fn store_for(host: &crate::host::Host, database_id: &str) -> Option<Arc<FoldDB>> {
    match host.owned.resolve(database_id) {
        Ok(ResolvedStore::Owner) => Some(Arc::clone(&host.db)),
        Ok(ResolvedStore::Owned(store)) => Some(store),
        Ok(ResolvedStore::Absent) | Err(_) => None,
    }
}

/// True when the author of a shared database this node owns can sign: it knows
/// the birth. A device that joined the database by id learns it from the relay.
pub(crate) fn owned_can_sign(host: &crate::host::Host, database_id: &str) -> bool {
    crate::database_author::owned(&host.home, database_id)
        .is_some_and(|author| author.birth().is_some())
}
