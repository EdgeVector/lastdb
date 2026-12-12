//! Host tracking of cloud sync status. Wire fields are the contract types; `owned` is
//! host-only and never appears on `/api/status`.

use std::collections::BTreeMap;

use lastdb_api::{
    StatusBlockedUpload, StatusCatchUp, StatusCloudSync, StatusCloudSyncDatabase, StatusCloudUsage,
    StatusDownloadSync, StatusReclaim, StatusRelay, StatusSnapshot, StatusSnapshotState,
    StatusUploadSync,
};

pub(crate) type BlockedUploadStatus = StatusBlockedUpload;
pub(crate) type CatchUpStatus = StatusCatchUp;
pub(crate) type CloudSyncStatus = StatusCloudSync;
pub(crate) type CloudUsage = StatusCloudUsage;
pub(crate) type ReclaimStatus = StatusReclaim;
pub(crate) type SnapshotState = StatusSnapshotState;
pub(crate) type SnapshotStatus = StatusSnapshot;
pub(crate) type RelayStatus = StatusRelay;

/// Per-database sync progress plus whether the database is owned by this node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct DatabaseSyncStatus {
    pub(crate) upload: StatusUploadSync,
    pub(crate) download: StatusDownloadSync,
    pub(crate) snapshot: Option<StatusSnapshot>,
    pub(crate) cleanup: Option<StatusReclaim>,
    pub(crate) usage: Option<StatusCloudUsage>,
    pub(crate) catch_up: Option<StatusCatchUp>,
    pub(crate) last_turn_error: Option<String>,
    pub(super) owned: bool,
}

impl DatabaseSyncStatus {
    /// The contract row for `/api/status` (no `owned`).
    pub(crate) fn into_row(self) -> StatusCloudSyncDatabase {
        StatusCloudSyncDatabase {
            upload: self.upload,
            download: self.download,
            snapshot: self.snapshot,
            cleanup: self.cleanup,
            usage: self.usage,
            catch_up: self.catch_up,
            last_turn_error: self.last_turn_error,
        }
    }
}

/// The status of a relay that named `revision`.
pub(super) fn relay_of(revision: u32) -> RelayStatus {
    RelayStatus {
        revision: Some(u64::from(revision)),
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
        manifest_sha256: None,
        through_seq: None,
        snapshot_seq: None,
        streams: None,
        message: None,
    }
}

/// Tracked facts that become the contract `cloud_sync` object.
pub(super) struct CloudSyncFacts {
    pub(super) connected: bool,
    pub(super) environment: Option<String>,
    pub(super) captures_accepted: bool,
    pub(super) payment_hold: bool,
    pub(super) last_error: Option<String>,
    pub(super) databases: BTreeMap<String, DatabaseSyncStatus>,
    pub(super) snapshot: SnapshotStatus,
    pub(super) reclaim: ReclaimStatus,
    pub(super) relay: RelayStatus,
}

/// Build the contract `cloud_sync` object from tracked rows.
pub(super) fn cloud_sync_status(facts: CloudSyncFacts) -> CloudSyncStatus {
    CloudSyncStatus {
        connected: facts.connected,
        environment: facts.environment,
        captures_accepted: facts.captures_accepted,
        payment_hold: facts.payment_hold,
        last_error: facts.last_error,
        databases: facts
            .databases
            .into_iter()
            .map(|(id, database)| (id, database.into_row()))
            .collect(),
        snapshot: facts.snapshot,
        reclaim: facts.reclaim,
        relay: facts.relay,
    }
}
