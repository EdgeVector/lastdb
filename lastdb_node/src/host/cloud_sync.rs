//! Thread-safe cloud sync status snapshot exposed via `GET /api/v2/status`.
//!
//! Upload, download, snapshot, cleanup, and turn-wide errors are tracked independently so a
//! successful pull never overwrites or clears an unresolved upload failure or blocked queue.

mod billing;
pub(crate) mod disk_convert;
mod tracker;
pub(crate) mod types;

use tracker::TrackerState;
use types::{cloud_sync_status, CloudSyncFacts};
pub(crate) use types::{
    empty_snapshot, BlockedUploadStatus, CatchUpStatus, CloudSyncStatus, CloudUsage, SnapshotState,
    SnapshotStatus, SweepStatus,
};

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;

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
                billing: billing::Billing::default(),
                boot_error,
                turn_error: None,
                move_waiting: None,
                move_refused: false,
                personal_database_id,
                databases: BTreeMap::new(),
                maintenance: BTreeMap::new(),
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
        eligible && host.sends_spool() && crate::in_process::restart_after_enrollment(&host.home)
    }

    pub(crate) fn record_error(&self, error: impl Into<String>) {
        let message = error.into();
        let mut guard = self.lock();
        guard.turn_error = Some(message);
        guard.refresh_payment_hold();
    }

    /// Why the home has not moved to Direct Sync yet. It shows while nothing else fails.
    pub(crate) fn set_move_waiting(&self, waiting: Option<String>) {
        self.lock().move_waiting = waiting;
    }

    /// Whether this home cannot move, so the relay stays its cloud copy and needs its upkeep.
    pub(crate) fn set_move_refused(&self, refused: bool) {
        self.lock().move_refused = refused;
    }

    pub(crate) fn move_refused(&self) -> bool {
        self.lock().move_refused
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

    /// Replace the per-stream pull observation. `None` clears a stale boundary after a listing or
    /// local-head read failed; it can never leave `caught_up` true.
    pub(crate) fn record_pull_observation(
        &self,
        database_id: &str,
        observation: Option<(bool, Vec<lastdb_api::owner_status::StatusPullStream>)>,
        owned: bool,
    ) {
        let mut guard = self.lock();
        let entry = guard.databases.entry(database_id.to_owned()).or_default();
        entry.owned = owned;
        if let Some((caught_up, streams)) = observation {
            entry.download.observation_boundary = Some(types::PULL_OBSERVATION_BOUNDARY.to_owned());
            entry.download.caught_up = Some(caught_up);
            entry.download.streams = Some(streams);
        } else {
            entry.download.observation_boundary = None;
            entry.download.caught_up = None;
            entry.download.streams = None;
        }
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

    /// The entry of one database that this build keeps and does not understand, as the turn
    /// just recomputed it: `None` when no stream waits at one. A database with nothing to
    /// report gets no entry here.
    pub(crate) fn record_needs_upgrade(
        &self,
        database_id: &str,
        needs_upgrade: Option<lastdb_api::StatusNeedsUpgrade>,
        owned: bool,
    ) {
        let mut guard = self.lock();
        if needs_upgrade.is_some() || guard.databases.contains_key(database_id) {
            let entry = guard.databases.entry(database_id.to_owned()).or_default();
            entry.owned = owned;
            entry.needs_upgrade = needs_upgrade;
        }
    }

    /// The LastDB versions this node saw on the streams of one database, with its own, as the
    /// turn just read them. A database with no stream read and nothing else to report gets no
    /// entry here.
    pub(crate) fn record_versions(
        &self,
        database_id: &str,
        versions: lastdb_api::StatusVersions,
        owned: bool,
    ) {
        let mut guard = self.lock();
        if !versions.streams.is_empty() || guard.databases.contains_key(database_id) {
            let entry = guard.databases.entry(database_id.to_owned()).or_default();
            entry.owned = owned;
            entry.versions = Some(versions);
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
    pub(crate) fn record_sweep(&self, database_id: &str, sweep: SweepStatus) {
        self.lock().maintenance(database_id).sweep = sweep;
    }

    /// Say why the sweep of the database that is due waits, or that it waits no longer, keeping
    /// the facts of the last sweep that finished.
    pub(crate) fn mark_sweep(&self, database_id: &str, message: Option<String>) {
        self.lock().maintenance(database_id).sweep.message = message;
    }

    /// Attach the snapshot and cleanup status of each database to its entry, once the entry
    /// exists. A database that ran no turn has no entry, and gets none here.
    pub(crate) fn attach_maintenance(&self, status: &mut CloudSyncStatus) {
        self.lock().attach_rows(&mut status.databases);
        if !status.sync_enabled {
            types::hide_billing(status);
        }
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
        let sync_enabled = crate::cloud::sync_enabled(&guard.home);
        cloud_sync_status(CloudSyncFacts {
            connected: guard.connected,
            environment: guard.environment.clone(),
            captures_accepted,
            sync_enabled,
            payment_hold: sync_enabled && guard.payment_hold,
            payment_failed: sync_enabled && guard.payment_failure(),
            billing_after_ms: guard
                .billing
                .after_ms
                .filter(|_| sync_enabled && guard.payment_hold),
            free_until_ms: guard
                .billing
                .free_until_ms
                .filter(|_| sync_enabled && !guard.payment_hold),
            billing_unavailable: sync_enabled && guard.unavailable(),
            last_error: guard
                .effective_last_error()
                .or_else(|| guard.move_waiting.clone()),
            databases,
            snapshot: default.snapshot,
            sweep: default.sweep,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(crate) fn is_payment_refusal(error: &str) -> bool {
    if error.contains(crate::cloud::PAYMENT_FAILED_MESSAGE)
        || error.contains(crate::cloud::PAYMENT_REQUIRED_MESSAGE)
        || error.contains("payment.subscription")
    {
        return true;
    }
    if !error.contains("HTTP 403") && !error.contains("HTTP 402") {
        return false;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<relay_protocol::ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|answer| answer.code == relay_protocol::ErrorCode::PaymentRequired)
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
