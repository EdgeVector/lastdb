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
//! - A shared database this node owns (`personal::turn`) counts the
//!   grants and decisions its owner devices signed, which its store keeps as
//!   signed-log rows. An owner device also reads the proposal streams of the
//!   members a grant let propose, keeps each undecided proposal as an inbox row,
//!   and decides it (`incorporate`).
//! - A shared database this node received is a replica (`personal::turn`)
//!   of the owner's streams. A member signs only proposals, sealed to the owner,
//!   which go up from the replica's spool.
//!
//! Every payload is sealed before it is signed, so the relay cannot read it. The
//! relay is a mailbox that checks grants but never decides what counts.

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
#[cfg(feature = "direct-r2-dev")]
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
mod proposal;
mod publish_state;
mod record_files;
mod relay;
mod send;
mod spawn;
mod stream_reader;
pub(crate) mod usage;
mod waiting;
mod wake;

use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;
use lastdb_cloud_api::scalar::Digest;

pub use crate::cloud::{explicit_relay_url, relay_base_url};
pub(crate) use personal::hold::write_refusal;
#[cfg(feature = "embedded")]
pub(crate) use personal::snapshot_uploading;
#[cfg(feature = "embedded")]
pub(crate) use personal::stop_snapshot_lanes_for_home;
pub(crate) use personal::{
    erase_database_copy, held, holds_creation, known_snapshot, last_sweep, request_snapshot,
    request_snapshot_erasing, request_sweep, snapshot_status, sweep_status, write_path, WritePath,
    SNAPSHOT_NOT_ADMITTED,
};
// publish_and_sweep is the only caller. The shipping lib has no embedded feature.
#[cfg(feature = "embedded")]
pub(crate) use personal::pending;
pub use personal::{account_databases, restore_databases, RestoreReport, SnapshotBase};
pub(crate) use personal::{read_attachment, ExportStream};
// A member's proposal: the owner socket's write call, and the embedded node's record write.
pub(crate) use proposal::submit as submit_share_write;
// The owner socket is the only caller. An embedded or iOS build has no socket.
#[cfg(not(any(feature = "embedded", target_os = "ios")))]
pub(crate) use proposal::{status as write_status, ContributionError};
pub use relay::hung_relay_must_timeout;

/// Resolve the relay base URL for one registered database entry.
///
/// Owned databases (`ReadKey::Derived`) use [`crate::host::Host::relay_base_url`], staying
/// `None` on an accountless home without an explicit relay so personal stores keep local
/// capture off. Joined shared databases (`ReadKey::Given`) resolve the host override,
/// `LASTDB_RELAY_URL`, a per-entry `relay` override, or the endpoint for the share link's
/// environment.
#[must_use]
pub(crate) fn database_relay_url(
    host: &crate::host::Host,
    entry: &crate::host::owned::Entry,
) -> Option<String> {
    match &entry.read_key {
        crate::host::owned::ReadKey::Derived => host.relay_base_url(),
        crate::host::owned::ReadKey::Given { link, owner, .. } => {
            if let Some(url) = host.relay_url_override.clone().or_else(explicit_relay_url) {
                return Some(url);
            }
            if let Some(url) = entry
                .relay
                .as_deref()
                .map(|raw| raw.trim().trim_end_matches('/'))
                .filter(|raw| !raw.is_empty())
            {
                return Some(url.to_owned());
            }
            let opened = crate::share_link::open(link).ok()?;
            if opened.database_id() != entry.id || opened.owner_hex() != owner {
                return None;
            }
            Some(opened.relay().to_owned())
        }
    }
}

#[must_use]
pub(crate) fn database_relay_url_by_id(
    host: &crate::host::Host,
    database_id: &str,
) -> Option<String> {
    let entry = host.owned.row_of(database_id)?;
    database_relay_url(host, &entry)
}

/// Relay URL for B2 attachment traffic (`blob/put`, attachment reads/restores).
///
/// Direct-R2 homes keep ordinary log sync off [`crate::host::Host::relay_base_url`]
/// (always `None`) while still using the enrolled DEV API for file attachments.
/// Prefer an explicit URL from the direct driver when one is in hand; this helper
/// covers later reads that only have the [`crate::host::Host`].
#[must_use]
pub(crate) fn database_attachment_relay_url(
    host: &crate::host::Host,
    database_id: &str,
) -> Option<String> {
    if host.direct_r2 {
        return host
            .relay_url_override
            .clone()
            .or_else(|| crate::cloud::relay_base_url(&host.home))
            .or_else(|| {
                let url = crate::profile::endpoints::cloud_api_url_for(
                    crate::profile::endpoints::Environment::Dev,
                );
                let trimmed = url.trim().trim_end_matches('/');
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            });
    }
    database_relay_url_by_id(host, database_id)
}

/// True when the home or at least one registered database has a resolved relay URL.
pub(crate) fn has_any_relay(host: &crate::host::Host) -> bool {
    host.relay_base_url().is_some()
        || host
            .owned
            .rows()
            .iter()
            .any(|entry| database_relay_url(host, entry).is_some())
}

/// Send the spool of every open database with a resolved relay to that relay, and do nothing
/// else of a sync turn. `Err` when no database is connected to cloud sync, or when a send did
/// not finish: the error of the default database as it is, and the error of any other database
/// after its id.
pub(crate) async fn send_spool(host: &crate::host::Host) -> Result<(), String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Err("cloud sync is off".to_owned());
    }
    #[cfg(feature = "direct-r2-dev")]
    if host.direct_r2 {
        return direct_r2::flush(host).await;
    }
    let mut clients: std::collections::BTreeMap<String, relay::RelayClient> =
        std::collections::BTreeMap::new();
    let mut any_connected = has_any_relay(host);
    let mut errors = Vec::new();
    for database in host.databases.all() {
        let Some(base) = database_relay_url_by_id(host, &database.id) else {
            continue;
        };
        any_connected = true;
        if !clients.contains_key(&base) {
            match relay::RelayClient::for_host(host, &base) {
                Ok(client) => {
                    clients.insert(base.clone(), client);
                }
                Err(error) => {
                    if database.id == host.owned.default_id() {
                        errors.insert(0, error);
                    } else {
                        errors.push(format!("database {}: {error}", database.id));
                    }
                    continue;
                }
            }
        }
        let Some(client) = clients.get(&base) else {
            continue;
        };
        if let Err(error) = personal::send_spool(host, client, &database).await {
            if database.id == host.owned.default_id() {
                errors.insert(0, error);
            } else {
                errors.push(format!("database {}: {error}", database.id));
            }
        }
    }
    if !any_connected {
        return Err("cloud sync is not connected".into());
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// Ready a database this device just created, before anyone can write it. On a direct-R2 home
/// its first snapshot must exist before the first write.
#[cfg(feature = "direct-r2-dev")]
pub(crate) async fn prepare_created(host: &crate::host::Host, database_id: &str) {
    if host.direct_r2 && host.databases.get(database_id).is_some() {
        Box::pin(direct_r2::stage_before_writes(host, database_id)).await;
    }
}

/// The startup step of every database: one that is behind what the relay kept takes the
/// newest snapshot and keeps its own stream (`personal::catch_up`). The daemon calls it after
/// the host boots and before it serves. Any database still holding `Mark::Replacing` after
/// this step — including on an offline start without a relay — is kept closed.
pub async fn catch_up_at_start(host: &Arc<crate::host::Host>) {
    if host.direct_r2 {
        return;
    }
    let failures = personal::catch_up_at_start(host).await;
    personal::settle_replacing_at_start(host, &failures).await;
    // A database that waits for a newer LastDB refuses local writes from the first request.
    personal::hold::derive_at_start(host).await;
}
pub use spawn::{note_write, spawn, sync_changed, sync_once, Versions};

/// Ask the embedded catch-up to run for `database_id`. The shipping daemon
/// does not call this: a device that fell behind re-execs instead.
#[cfg(feature = "embedded")]
pub(crate) fn note_database_behind(host: &crate::host::Host, database_id: &str) {
    personal::note_behind(host, database_id);
}
pub(crate) use waiting::{open_waiting, Waited};
#[cfg(feature = "embedded")]
pub(crate) use wake::await_until;
pub use wake::request_wake;
pub(crate) use wake::{wake_for_read, wake_loop, wake_retry_now};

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
    if !host.is_local_dev_relay() && !crate::host::has_cloud_credentials(&host.home) {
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
