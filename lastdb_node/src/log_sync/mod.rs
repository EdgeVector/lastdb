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
/// Before the store of a database this node joins opens for the first time: when the relay
/// holds a snapshot of it, install the snapshot beside the place of the store, so the one
/// open moves it in and the node does not restart to catch up. `owner`: the node key of the
/// owner of the database, in hex. `true`: a snapshot waits, and the caller calls
/// [`finish_join`] after the open, or [`abandon_join`] when it does not open the store.
/// `false`: nothing was written; the store opens empty and reads from the first entries.
pub(crate) async fn prepare_join(
    host: &crate::host::Host,
    database_id: &str,
    owner: &str,
    store: &Path,
) -> bool {
    let Some(base) = relay_base_url(&host.home) else {
        return false;
    };
    let prepared = match relay::RelayClient::for_host(host, &base) {
        Ok(client) => personal::prepare_join(host, &client, database_id, owner, store).await,
        Err(error) => Err(error),
    };
    let prepared = prepared.unwrap_or_else(|error| {
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "the snapshot of a database this node joins was not installed before its store opened");
        false
    });
    // The store opens on the snapshot before it is adopted. No request reaches it until the
    // join ends: the node serves, so the table holds the database back.
    if prepared {
        host.databases.hold(database_id);
    }
    prepared
}

/// The join of `database_id` ended: it answers requests from here on.
fn open_to_requests(host: &crate::host::Host, database_id: &str) {
    use std::io::Write as _;
    if host.databases.release(database_id) {
        let _ = writeln!(
            std::io::stdout().lock(),
            "lastdbd: database {database_id} opens to requests"
        );
    }
}

/// After the store of a database that [`prepare_join`] prepared opened: adopt the snapshot.
/// The database answers no request before this ends: the snapshot is adopted and the
/// alternate-key lookups of the store are ready, as after any catch-up.
pub(crate) async fn finish_join(host: &crate::host::Host, database_id: &str) {
    let client = relay_base_url(&host.home)
        .ok_or_else(|| "cloud sync is not connected".to_owned())
        .and_then(|base| relay::RelayClient::for_host(host, &base));
    match client {
        Ok(client) => personal::start_joined(host, &client, database_id).await,
        Err(error) => {
            tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "a database this node joined has no relay client to adopt its snapshot");
        }
    }
    open_to_requests(host, database_id);
}

/// The store of a database that [`prepare_join`] prepared does not open: remove what it wrote.
pub(crate) fn abandon_join(host: &crate::host::Host, database_id: &str, store: &Path) {
    personal::abandon_join(host, database_id, store);
    host.databases.release(database_id);
}
pub use spawn::spawn;
pub use wake::request_wake;
pub(crate) use wake::wake_loop;

/// An owned database that a write names.
pub(crate) struct WriteTarget {
    /// Its 64-hex id.
    pub(crate) id: String,
}

/// The owned database a write names by id or by name, or the personal database
/// when it names none. `None` for a database this node does not own.
pub(crate) fn write_target(
    host: &crate::host::Host,
    selector: Option<&str>,
) -> Option<WriteTarget> {
    let id = match selector {
        None => host.owned.default_id().to_owned(),
        Some(selector) => host.owned.id_of(selector)?,
    };
    Some(WriteTarget { id })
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

/// The open store of the database `database_id` for its sync, whether it answers requests
/// yet or not.
pub(crate) fn sync_store(host: &crate::host::Host, database_id: &str) -> Option<Arc<FoldDB>> {
    let database = host.databases.get(database_id)?;
    Some(Arc::clone(&database.store))
}

/// The store of `database_id` as a request sees it, when it is a database of this node's
/// registry: one this node made or joined as an owner.
pub(crate) fn store_for(host: &crate::host::Host, database_id: &str) -> Option<Arc<FoldDB>> {
    host.registry_store(database_id).ok().flatten()
}

/// True when this node signs the record writes of the database `database_id`: its author
/// signs for the owner and knows the birth. A device that joined the database by id learns
/// the birth from the relay.
pub(crate) fn owned_can_sign(host: &crate::host::Host, database_id: &str) -> bool {
    crate::database_author::of(&host.home, database_id)
        .is_some_and(|author| author.owner() && author.birth().is_some())
}
