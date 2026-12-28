//! Host tracking of cloud sync status. Wire fields are the contract types; `owned` is
//! host-only and never appears on `/api/v2/status`.

use std::collections::BTreeMap;

use lastdb_api::owner_status::StatusPullStream;
use lastdb_api::{
    StatusBlockedUpload, StatusCatchUp, StatusCloudSync, StatusCloudSyncDatabase, StatusCloudUsage,
    StatusDownloadSync, StatusSnapshot, StatusSnapshotState, StatusSweep, StatusUploadSync,
};

pub(crate) type BlockedUploadStatus = StatusBlockedUpload;
pub(crate) type CatchUpStatus = StatusCatchUp;
pub(crate) type CloudSyncStatus = StatusCloudSync;
pub(crate) type CloudUsage = StatusCloudUsage;
pub(crate) type SweepStatus = StatusSweep;
pub(crate) type SnapshotState = StatusSnapshotState;
pub(crate) type SnapshotStatus = StatusSnapshot;

pub(crate) const PULL_OBSERVATION_BOUNDARY: &str = "after_relay_listing_pull";

/// Facts read at one pull boundary before they become a stable contract row.
pub(crate) struct PullStreamFacts {
    pub(crate) stream: String,
    pub(crate) relay_seq: u64,
    pub(crate) relay_entry_id: String,
    pub(crate) local_seq: Option<u64>,
    pub(crate) local_entry_id: Option<String>,
    pub(crate) paused: bool,
    pub(crate) held: bool,
}

/// Sort and classify every required stream observed by one pull.
pub(crate) fn pull_streams(
    mut facts: Vec<PullStreamFacts>,
    listing_complete: bool,
    read_error: bool,
) -> (bool, Vec<StatusPullStream>) {
    facts.sort_by(|left, right| left.stream.cmp(&right.stream));
    let rows: Vec<_> = facts
        .into_iter()
        .map(|fact| {
            let matching = fact.local_seq == Some(fact.relay_seq)
                && fact.local_entry_id.as_deref() == Some(&fact.relay_entry_id);
            let conflict = fact.local_seq.is_some_and(|seq| seq > fact.relay_seq)
                || (fact.local_seq == Some(fact.relay_seq) && !matching);
            let state = if fact.paused {
                "paused"
            } else if fact.held {
                "held"
            } else if matching {
                "matching"
            } else if read_error || conflict {
                "error"
            } else {
                "missing"
            };
            StatusPullStream {
                stream: fact.stream,
                relay_seq: fact.relay_seq,
                relay_entry_id: fact.relay_entry_id,
                local_seq: fact.local_seq,
                local_entry_id: fact.local_entry_id,
                state: state.to_owned(),
            }
        })
        .collect();
    let caught_up =
        listing_complete && !read_error && rows.iter().all(|row| row.state == "matching");
    (caught_up, rows)
}

/// Per-database sync progress plus whether the database is owned by this node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct DatabaseSyncStatus {
    pub(crate) upload: StatusUploadSync,
    pub(crate) download: StatusDownloadSync,
    pub(crate) snapshot: Option<StatusSnapshot>,
    pub(crate) cleanup: Option<StatusSweep>,
    pub(crate) usage: Option<StatusCloudUsage>,
    pub(crate) catch_up: Option<StatusCatchUp>,
    pub(crate) last_turn_error: Option<String>,
    pub(crate) needs_upgrade: Option<lastdb_api::StatusNeedsUpgrade>,
    pub(crate) versions: Option<lastdb_api::StatusVersions>,
    pub(super) owned: bool,
}

impl DatabaseSyncStatus {
    /// The contract row for `/api/v2/status` (no `owned`).
    pub(crate) fn into_row(self) -> StatusCloudSyncDatabase {
        StatusCloudSyncDatabase {
            upload: self.upload,
            download: self.download,
            snapshot: self.snapshot,
            cleanup: self.cleanup,
            usage: self.usage,
            catch_up: self.catch_up,
            last_turn_error: self.last_turn_error,
            needs_upgrade: self.needs_upgrade,
            versions: self.versions,
        }
    }
}

/// Empty snapshot object used before this node has recorded one.
pub(crate) fn empty_snapshot() -> SnapshotStatus {
    SnapshotStatus {
        state: SnapshotState::None,
        taken_at_ms: None,
        files: None,
        bytes: None,
        relay: None,
        manifest_blob_id: None,
        last_seq: None,
        seq: None,
        streams: None,
        message: None,
    }
}

/// Tracked facts that become the contract `cloud_sync` object.
pub(super) struct CloudSyncFacts {
    pub(super) connected: bool,
    pub(super) environment: Option<String>,
    pub(super) captures_accepted: bool,
    pub(super) sync_enabled: bool,
    pub(super) payment_hold: bool,
    pub(super) payment_failed: bool,
    pub(super) billing_after_ms: Option<u64>,
    pub(super) free_until_ms: Option<u64>,
    pub(super) billing_unavailable: bool,
    pub(super) last_error: Option<String>,
    pub(super) databases: BTreeMap<String, DatabaseSyncStatus>,
    pub(super) snapshot: SnapshotStatus,
    pub(super) sweep: SweepStatus,
}

/// Build the contract `cloud_sync` object from tracked rows.
pub(super) fn cloud_sync_status(facts: CloudSyncFacts) -> CloudSyncStatus {
    let mut status = CloudSyncStatus {
        sync_enabled: facts.sync_enabled,
        payment_failed: facts.payment_failed,
        billing_after_ms: facts.billing_after_ms,
        free_until_ms: facts.free_until_ms,
        billing_unavailable: facts.billing_unavailable,
        connected: facts.connected,
        environment: facts.environment,
        captures_accepted: facts.captures_accepted,
        payment_hold: facts.payment_hold,
        last_error: if facts.payment_failed {
            Some(crate::cloud::PAYMENT_FAILED_MESSAGE.to_owned())
        } else {
            facts.last_error
        },
        databases: facts
            .databases
            .into_iter()
            .map(|(id, database)| (id, database.into_row()))
            .collect(),
        snapshot: facts.snapshot,
        sweep: facts.sweep,
    };
    if !status.sync_enabled {
        hide_billing(&mut status);
    }
    status
}

/// Preserve local queue positions and other errors while the user has opted out.
pub(super) fn hide_billing(status: &mut CloudSyncStatus) {
    fn visible(err: &str) -> bool {
        !super::is_payment_refusal(err) && !super::billing::unavailable(err)
    }
    fn hide(message: &mut Option<String>) {
        if message.as_deref().is_some_and(|s| !visible(s)) {
            *message = None;
        }
    }
    hide(&mut status.last_error);
    hide(&mut status.snapshot.message);
    hide(&mut status.sweep.message);
    for db in status.databases.values_mut() {
        hide(&mut db.upload.last_error);
        if db
            .upload
            .oldest_blocked
            .as_ref()
            .is_some_and(|b| !visible(&b.reason))
        {
            db.upload.oldest_blocked = None;
        }
        hide(&mut db.download.last_error);
        hide(&mut db.last_turn_error);
        if let Some(snapshot) = &mut db.snapshot {
            hide(&mut snapshot.message);
        }
        if let Some(cleanup) = &mut db.cleanup {
            hide(&mut cleanup.message);
        }
    }
}
