//! In-memory cloud sync facts for one node, and the status derived from them.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::types::{
    empty_snapshot, DatabaseSyncStatus, ReclaimStatus, RelayStatus, SnapshotStatus,
};
use super::{is_payment_refusal, read_home_connection};

pub(super) struct TrackerState {
    pub(super) home: PathBuf,
    pub(super) booted_without_relay: bool,
    pub(super) connected: bool,
    pub(super) environment: Option<String>,
    pub(super) payment_hold: bool,
    pub(super) boot_error: Option<String>,
    pub(super) turn_error: Option<String>,
    pub(super) personal_database_id: Option<String>,
    pub(super) databases: BTreeMap<String, DatabaseSyncStatus>,
    /// The snapshot and the sweep of each database, by id.
    pub(super) maintenance: BTreeMap<String, Maintenance>,
    pub(super) relay: RelayStatus,
}

/// The snapshot and the sweep of one database.
#[derive(Clone)]
pub(super) struct Maintenance {
    pub(super) snapshot: SnapshotStatus,
    pub(super) reclaim: ReclaimStatus,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            snapshot: empty_snapshot(),
            reclaim: ReclaimStatus::default(),
        }
    }
}

impl TrackerState {
    fn has_payment_error(&self) -> bool {
        self.boot_error.as_deref().is_some_and(is_payment_refusal)
            || self.turn_error.as_deref().is_some_and(is_payment_refusal)
            || self.databases.values().filter(|db| db.owned).any(|db| {
                [
                    db.upload.last_error.as_deref(),
                    db.download.last_error.as_deref(),
                    db.last_turn_error.as_deref(),
                ]
                .into_iter()
                .flatten()
                .any(is_payment_refusal)
            })
    }

    pub(super) fn maintenance(&mut self, database_id: &str) -> &mut Maintenance {
        self.maintenance.entry(database_id.to_owned()).or_default()
    }

    pub(super) fn attach_rows(
        &self,
        databases: &mut BTreeMap<String, lastdb_api::StatusCloudSyncDatabase>,
    ) {
        // Every entry holds both: the facts this node kept, or the empty state before it
        // kept any.
        for (id, db) in databases {
            let kept = self.maintenance.get(id).cloned().unwrap_or_default();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.reclaim);
        }
    }

    pub(super) fn attach_tracked(&self, databases: &mut BTreeMap<String, DatabaseSyncStatus>) {
        for (id, db) in databases {
            let kept = self.maintenance.get(id).cloned().unwrap_or_default();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.reclaim);
        }
    }

    pub(super) fn refresh_payment_hold(&mut self) {
        self.payment_hold = self.has_payment_error();
    }

    pub(super) fn refresh_connection_if_disconnected(&mut self) {
        if !self.connected {
            let (connected, environment, boot_error) = read_home_connection(&self.home);
            if connected || boot_error != self.boot_error {
                self.connected = connected;
                self.environment = environment;
                self.boot_error = boot_error;
                self.refresh_payment_hold();
            }
        }
    }

    fn personal_owned(&self) -> Option<&DatabaseSyncStatus> {
        self.personal_database_id
            .as_ref()
            .and_then(|id| self.databases.get(id))
            .filter(|db| db.owned)
    }

    /// Derive the top-level connection error without letting a clean pull mask a blocked upload
    /// or letting a foreign `ReadKey::Given` database override this node's own cloud health.
    pub(super) fn effective_last_error(&self) -> Option<String> {
        self.boot_error
            .as_ref()
            .or_else(|| self.personal_owned()?.upload.last_error.as_ref())
            .or_else(|| {
                self.databases
                    .values()
                    .filter(|db| db.owned)
                    .find_map(|db| db.upload.last_error.as_ref())
            })
            .or(self.turn_error.as_ref())
            .or_else(|| self.personal_owned()?.download.last_error.as_ref())
            .or_else(|| {
                self.databases
                    .values()
                    .filter(|db| db.owned)
                    .find_map(|db| db.download.last_error.as_ref())
            })
            .cloned()
    }
}
