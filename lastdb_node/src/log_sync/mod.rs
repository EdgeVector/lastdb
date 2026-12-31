//! Signed-log sync of the databases of this node (Direct Sync).
//!
//! Every database runs the same code (`personal`, `direct_r2`): its store signs each write in
//! the commit that stores it and keeps it in the spool, the sender publishes the spool, and the
//! receiver reads every other stream it may read from the head row of that stream and applies
//! each entry with the stamps the store keeps for each part of a record. Personal, owned shared
//! and received shared databases differ only in their grants:
//!
//! - The personal database has none. Every device of the owner signs its own
//!   stream with the one node key, and only that key counts.
//! - A shared database this node owns counts the grants and decisions its owner devices signed,
//!   which its store keeps as signed-log rows. An owner device also reads the proposal streams
//!   of the members a grant let propose, keeps each undecided proposal as an inbox row, and
//!   decides it (`incorporate`).
//! - A shared database this node received is a replica of the owner's streams. A member signs
//!   only proposals, sealed to the owner, which go up from the replica's spool.
//!
//! Every payload is sealed before it is signed, so the cloud cannot read it. It checks grants
//! but never decides what counts.

pub(crate) mod creation {
    pub(crate) use crate::database_creation::mint;
}
mod blob_transfer;
mod chain_author;
pub(crate) mod chain_error;
pub(crate) mod chain_grant;
pub(crate) mod chain_read;
mod chain_renewal;
mod database_locks;
pub mod direct_r2;
pub(crate) mod grant_operation;
pub(crate) mod publication;
mod device {
    pub(super) use crate::device_identity::device_id;
}
mod incorporate;
mod incorporate_publish;
mod personal;
#[cfg(feature = "proof-future-label")]
mod proof_future;
#[cfg(feature = "proof-future-label")]
mod proof_future;
mod proposal;
mod publish_state;
mod record_files;
mod relay;
mod send;
#[cfg(feature = "embedded")]
pub(crate) mod sync_report;
pub(crate) mod usage;
mod waiting;
mod wake;

use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;
use lastdb_cloud_api::scalar::Digest;

pub use crate::cloud::{explicit_relay_url, relay_base_url};
pub use personal::account_databases;
pub(crate) use personal::hold::write_refusal;
pub(crate) use personal::{
    held, holds_creation, known_snapshot, request_snapshot, snapshot_status, write_path, WritePath,
    SNAPSHOT_NOT_ADMITTED,
};
pub(crate) use personal::{read_attachment, ExportStream};
// A member's proposal: the owner socket's write call, and the embedded node's record write.
#[cfg(any(feature = "embedded", not(target_os = "ios")))]
pub(crate) use proposal::status as write_status;
pub(crate) use proposal::submit as submit_share_write;
// The owner socket is the only caller. An embedded or iOS build has no socket.
#[cfg(not(any(feature = "embedded", target_os = "ios")))]
pub(crate) use proposal::ContributionError;

/// The relay that carries the attachments of this home's databases.
#[must_use]
pub(crate) fn attachment_relay_url(host: &crate::host::Host) -> Option<String> {
    crate::cloud::direct_sync_relay(&host.home)
}

/// Wait until every queued write of this home is up. `Err` when cloud sync is off, or when the
/// upload did not finish.
pub(crate) async fn send_spool(host: &crate::host::Host) -> Result<(), String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Err("cloud sync is off".to_owned());
    }
    direct_r2::flush(host).await
}
#[cfg(feature = "embedded")]
pub use sync_report::{DatabaseSync, SyncOutcome, SyncReport};

pub(crate) use waiting::{open_waiting, Waited};
#[cfg(feature = "embedded")]
pub(crate) use wake::await_until;
pub use wake::request_wake;
pub(crate) use wake::{wake_for_read, wake_for_refresh, wake_loop, wake_retry_now};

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

pub(crate) fn wait_for_enrollment(host: &crate::host::Host, _database_id: &str) -> CloudState {
    if !crate::cloud::local_development_relay() && !crate::host::has_cloud_credentials(&host.home) {
        return CloudState::NoAccount;
    }
    // Saved credentials count as enrolled; this check does not ask the
    // account service.
    CloudState::Enrolled
}

/// Record the pending count of a database whose open store a request reached: the
/// entries in its spool that the relay has not acknowledged.
pub(crate) fn note_pending(database_id: &str, replica: &FoldDB) {
    let status = replica.db_ops().native_runtime().accepted_status();
    publish_state::note_pending(database_id, status.head.saturating_sub(status.acked));
}

pub(crate) fn publish_row(database_id: &str, signed_log: bool) -> lastdb_api::DatabasesPublish {
    publish_state::row(database_id, signed_log)
}

/// The store of the database `database_id` as a request sees it, when it is open: any
/// database of this node.
pub(crate) fn open_store(host: &crate::host::Host, database_id: &str) -> Option<Arc<FoldDB>> {
    match host.databases.find(database_id) {
        Some(Ok(database)) => Some(Arc::clone(&database.store)),
        Some(Err(_)) | None => None,
    }
}
