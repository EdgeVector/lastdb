//! Thread-safe cloud sync status snapshot exposed via `GET /api/status`.
//!
//! Upload, download, snapshot, cleanup, and turn-wide errors are tracked independently so a
//! successful pull never overwrites or clears an unresolved upload failure or blocked queue.

pub(crate) mod disk_convert;
pub(crate) mod types;

use types::{cloud_sync_status, empty_snapshot, relay_of, DatabaseSyncStatus, RelayStatus};
pub(crate) use types::{
    BlockedUploadStatus, CatchUpStatus, CloudSyncStatus, CloudUsage, ReclaimStatus, SnapshotState,
    SnapshotStatus,
};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

struct TrackerState {
    home: PathBuf,
    booted_without_relay: bool,
    connected: bool,
    environment: Option<String>,
    payment_hold: bool,
    boot_error: Option<String>,
    turn_error: Option<String>,
    personal_database_id: Option<String>,
    databases: BTreeMap<String, DatabaseSyncStatus>,
    /// The snapshot and the sweep of each database, by id.
    maintenance: BTreeMap<String, Maintenance>,
    relay: RelayStatus,
}

/// The snapshot and the sweep of one database.
#[derive(Clone)]
struct Maintenance {
    snapshot: SnapshotStatus,
    reclaim: ReclaimStatus,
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

    fn maintenance(&mut self, database_id: &str) -> &mut Maintenance {
        self.maintenance.entry(database_id.to_owned()).or_default()
    }

    fn attach_rows(&self, databases: &mut BTreeMap<String, lastdb_api::StatusCloudSyncDatabase>) {
        // Every entry holds both: the facts this node kept, or the empty state before it
        // kept any.
        for (id, db) in databases {
            let kept = self.maintenance.get(id).cloned().unwrap_or_default();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.reclaim);
        }
    }

    fn attach_tracked(&self, databases: &mut BTreeMap<String, DatabaseSyncStatus>) {
        for (id, db) in databases {
            let kept = self.maintenance.get(id).cloned().unwrap_or_default();
            db.snapshot = Some(kept.snapshot);
            db.cleanup = Some(kept.reclaim);
        }
    }

    fn refresh_payment_hold(&mut self) {
        self.payment_hold = self.has_payment_error();
    }

    fn refresh_connection_if_disconnected(&mut self) {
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
    fn effective_last_error(&self) -> Option<String> {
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

pub(crate) struct CloudSyncTracker {
    state: Mutex<TrackerState>,
}

impl CloudSyncTracker {
    /// `default_id`: the database whose snapshot and cleanup the status shows at its top.
    pub(crate) fn from_boot(home: &Path, default_id: &str, has_relay: bool) -> Self {
        let booted_without_relay = !has_relay;
        let (connected, environment, boot_error) = read_home_connection(home);
        let personal_database_id = Some(default_id.to_owned());
        let payment_hold = boot_error.as_deref().is_some_and(is_payment_refusal);
        Self {
            state: Mutex::new(TrackerState {
                home: home.to_path_buf(),
                booted_without_relay,
                connected,
                environment,
                payment_hold,
                boot_error,
                turn_error: None,
                personal_database_id,
                databases: BTreeMap::new(),
                maintenance: BTreeMap::new(),
                relay: RelayStatus::default(),
            }),
        }
    }

    /// Trigger a clean in-place soft restart when the daemon booted without
    /// a relay, at least one open owned database is still uncaptured, and
    /// relay credentials have now been enrolled.
    pub(crate) fn wake_or_restart_if_uncaptured(
        &self,
        host: &crate::host::Host,
        has_uncaptured: bool,
    ) -> bool {
        let eligible = {
            let mut guard = self.lock();
            guard.refresh_connection_if_disconnected();
            guard.booted_without_relay && has_uncaptured
        };
        eligible
            && host.relay_base_url().is_some()
            && crate::in_process::restart_after_enrollment(&host.home)
    }

    pub(crate) fn record_error(&self, error: impl Into<String>) {
        let message = error.into();
        let mut guard = self.lock();
        guard.turn_error = Some(message);
        guard.refresh_payment_hold();
    }

    /// Clear only the turn-wide error slot; per-database upload and download errors stay active
    /// until their own upload or pull succeeds.
    pub(crate) fn clear_turn_error(&self) {
        let mut guard = self.lock();
        guard.turn_error = None;
        guard.refresh_payment_hold();
    }

    /// Record one database's upload position, error, and oldest blocked entry (none after a clean
    /// upload drain). Never modifies `download`.
    pub(crate) fn record_upload(
        &self,
        database_id: &str,
        head: u64,
        confirmed_through: u64,
        error: Option<String>,
        oldest_blocked: Option<BlockedUploadStatus>,
        owned: bool,
    ) {
        let mut guard = self.lock();
        let entry = guard.databases.entry(database_id.to_owned()).or_default();
        entry.owned = owned;
        entry.upload.spool_head = Some(head);
        entry.upload.spool_confirmed_through = Some(confirmed_through);
        entry.upload.oldest_blocked = if error.is_some() {
            oldest_blocked
        } else {
            None
        };
        entry.upload.last_error = error;
        guard.refresh_payment_hold();
    }

    /// Record an upload failure discovered before the sender ran (such as `list_streams` failing
    /// while local writes wait in the spool) without overwriting an already-recorded upload error.
    pub(crate) fn record_upload_if_unreported(
        &self,
        database_id: &str,
        head: u64,
        confirmed_through: u64,
        error: String,
        oldest_blocked: BlockedUploadStatus,
        owned: bool,
    ) {
        let mut guard = self.lock();
        let entry = guard.databases.entry(database_id.to_owned()).or_default();
        entry.owned = owned;
        entry.upload.spool_head = Some(head);
        entry.upload.spool_confirmed_through = Some(confirmed_through);
        if entry.upload.last_error.is_none() {
            entry.upload.last_error = Some(error);
            entry.upload.oldest_blocked = Some(oldest_blocked);
        }
        guard.refresh_payment_hold();
    }

    /// Refresh queue positions while a refused member's uploads wait in their hold window,
    /// preserving the active upload refusal and oldest blocked entry.
    pub(crate) fn refresh_upload_queue(&self, database_id: &str, head: u64, confirmed: u64) {
        let mut guard = self.lock();
        let entry = guard.databases.entry(database_id.to_owned()).or_default();
        entry.upload.spool_head = Some(head);
        entry.upload.spool_confirmed_through = Some(confirmed);
        if head <= confirmed {
            entry.upload.last_error = None;
            entry.upload.oldest_blocked = None;
            guard.refresh_payment_hold();
        }
    }

    /// Record the result of reading remote streams for one database. Never modifies `upload`.
    pub(crate) fn record_download(
        &self,
        database_id: &str,
        applied_through: Option<u64>,
        error: Option<String>,
        owned: bool,
    ) {
        let mut guard = self.lock();
        let entry = guard.databases.entry(database_id.to_owned()).or_default();
        entry.owned = owned;
        if let Some(through) = applied_through {
            entry.download.applied_through = Some(through);
        }
        entry.download.last_error = error;
        guard.refresh_payment_hold();
    }

    /// Where the catch-up of one database stands, or `None` once it ended.
    pub(crate) fn record_catch_up(&self, database_id: &str, catch_up: Option<CatchUpStatus>) {
        let mut guard = self.lock();
        if catch_up.is_some() || guard.databases.contains_key(database_id) {
            let entry = guard.databases.entry(database_id.to_owned()).or_default();
            entry.catch_up = catch_up;
        }
    }

    /// How the last turn of one database ended: `None` for a clean turn. A clean turn makes
    /// no entry for a database that has none.
    pub(crate) fn record_turn(&self, database_id: &str, error: Option<String>, owned: bool) {
        let mut guard = self.lock();
        if error.is_some() || guard.databases.contains_key(database_id) {
            let entry = guard.databases.entry(database_id.to_owned()).or_default();
            entry.owned = owned;
            entry.last_turn_error = error;
            guard.refresh_payment_hold();
        }
    }

    /// The snapshot of the database `database_id` that this node just published or installed.
    pub(crate) fn record_snapshot(&self, database_id: &str, snapshot: SnapshotStatus) {
        self.lock().maintenance(database_id).snapshot = snapshot;
    }

    /// Mark the snapshot of the database as `state` (in progress or blocked), keeping the facts
    /// of the newest one.
    pub(crate) fn mark_snapshot(
        &self,
        database_id: &str,
        state: SnapshotState,
        message: Option<String>,
    ) {
        let mut guard = self.lock();
        let snapshot = &mut guard.maintenance(database_id).snapshot;
        snapshot.state = state;
        snapshot.message = message;
    }

    /// What the relay held of the database after the sweep that just finished, or that the node
    /// kept on disk.
    pub(crate) fn record_reclaim(&self, database_id: &str, reclaim: ReclaimStatus) {
        self.lock().maintenance(database_id).reclaim = reclaim;
    }

    /// Say why the sweep of the database that is due waits, or that it waits no longer, keeping
    /// the facts of the last sweep that finished.
    pub(crate) fn mark_reclaim(&self, database_id: &str, message: Option<String>) {
        self.lock().maintenance(database_id).reclaim.message = message;
    }

    /// The contract revision the relay named on its last answer of a sync turn.
    pub(crate) fn record_relay_revision(&self, revision: u32) {
        let mut guard = self.lock();
        let revision = u64::from(revision);
        if guard.relay.revision != Some(revision) {
            guard.relay = relay_of(revision as u32);
        }
    }

    /// Attach the snapshot and cleanup status of each database to its entry, once the entry
    /// exists. A database that ran no turn has no entry, and gets none here.
    pub(crate) fn attach_maintenance(&self, status: &mut CloudSyncStatus) {
        self.lock().attach_rows(&mut status.databases);
    }

    /// The status of the node. The snapshot and the sweep at its top are the ones of the
    /// default database; every database has its own in its entry.
    pub(crate) fn snapshot(&self, captures_accepted: bool) -> CloudSyncStatus {
        let mut guard = self.lock();
        guard.refresh_connection_if_disconnected();
        let mut databases = guard.databases.clone();
        guard.attach_tracked(&mut databases);
        let default = guard
            .personal_database_id
            .as_ref()
            .and_then(|id| guard.maintenance.get(id))
            .cloned()
            .unwrap_or_default();
        cloud_sync_status(
            guard.connected,
            guard.environment.clone(),
            captures_accepted,
            guard.payment_hold,
            guard.effective_last_error(),
            databases,
            default.snapshot,
            default.reclaim,
            guard.relay.clone(),
        )
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(crate) fn is_payment_refusal(error: &str) -> bool {
    if error.contains(crate::cloud::PAYMENT_REQUIRED_MESSAGE)
        || error.contains("payment.subscription")
    {
        return true;
    }
    if !error.contains("HTTP 403") && !error.contains("HTTP 402") {
        return false;
    }
    let relay_payment = error
        .find('{')
        .and_then(|at| serde_json::from_str::<relay_protocol::ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|answer| answer.code == relay_protocol::ErrorCode::PaymentRequired);
    let body = error
        .split_once(": ")
        .map_or(error.as_bytes(), |(_, text)| text.as_bytes());
    relay_payment || crate::cloud::is_payment_subscription_error(403, body)
}

fn read_home_connection(home: &Path) -> (bool, Option<String>, Option<String>) {
    match crate::cloud::load_saved_credentials(home) {
        Ok(Some(saved)) => {
            let env = saved
                .connection
                .as_ref()
                .map(|c| c.environment.clone())
                .or_else(|| saved.environment().map(|e| e.as_str().to_owned()));
            (true, env, None)
        }
        Ok(None) => (false, None, None),
        Err(err) => (false, None, Some(err)),
    }
}
