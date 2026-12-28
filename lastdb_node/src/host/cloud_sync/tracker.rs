//! In-memory cloud sync facts for one node, and the status derived from them.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::read_home_connection;
use super::types::{empty_snapshot, DatabaseSyncStatus, SnapshotStatus, SweepStatus};

pub(super) struct TrackerState {
    pub(super) home: PathBuf,
    pub(super) booted_without_relay: bool,
    pub(super) connected: bool,
    pub(super) environment: Option<String>,
    pub(super) billing: super::billing::Billing,
    pub(super) payment_hold: bool,
    pub(super) boot_error: Option<String>,
    pub(super) turn_error: Option<String>,
    /// Why the home has not moved to Direct Sync yet.
    pub(super) move_waiting: Option<String>,
    pub(super) move_refused: bool,
    pub(super) personal_database_id: Option<String>,
    pub(super) databases: BTreeMap<String, DatabaseSyncStatus>,
    /// The snapshot and the sweep of each database, by id.
    pub(super) maintenance: BTreeMap<String, Maintenance>,
}

/// The snapshot and the sweep of one database.
#[derive(Clone)]
pub(super) struct Maintenance {
    pub(super) snapshot: SnapshotStatus,
    pub(super) sweep: SweepStatus,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            snapshot: empty_snapshot(),
            sweep: SweepStatus::default(),
        }
    }
}

fn load_maintenance(home: &Path, database_id: &str) -> Maintenance {
    Maintenance {
        snapshot: crate::log_sync::known_snapshot(home, database_id).unwrap_or_else(empty_snapshot),
        sweep: crate::log_sync::last_sweep(home, database_id).unwrap_or_default(),
    }
}

impl TrackerState {
    pub(super) fn maintenance(&mut self, database_id: &str) -> &mut Maintenance {
        let home = &self.home;
        self.maintenance
            .entry(database_id.to_owned())
            .or_insert_with(|| load_maintenance(home, database_id))
    }

    pub(super) fn default_maintenance(&mut self) -> Maintenance {
        let Some(id) = self.personal_database_id.clone() else {
            return Maintenance::default();
        };
        self.maintenance(&id).clone()
    }

    pub(super) fn attach_rows(
        &mut self,
        databases: &mut BTreeMap<String, lastdb_api::StatusCloudSyncDatabase>,
    ) {
        // Every entry holds both: the facts this node kept, or the empty state before it
        // kept any.
        for (id, db) in databases {
            let kept = self.maintenance(id).clone();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.sweep);
        }
    }

    pub(super) fn attach_tracked(&mut self, databases: &mut BTreeMap<String, DatabaseSyncStatus>) {
        for (id, db) in databases {
            let kept = self.maintenance(id).clone();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.sweep);
        }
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
