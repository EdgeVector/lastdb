//! Explicit conversions between HTTP status types (`GET /api/status`) and
//! versioned on-disk DTOs (`contracts/disk_format::dto_sync`).

use disk_format::dto_sync::{
    CloudUsageCountsFile, ReclaimLastFile, SnapshotKnownFile, SnapshotKnownState,
};

use super::types::{CloudUsage, ReclaimStatus, SnapshotState, SnapshotStatus};

impl From<SnapshotKnownState> for SnapshotState {
    fn from(state: SnapshotKnownState) -> Self {
        match state {
            SnapshotKnownState::None => Self::None,
            SnapshotKnownState::InProgress => Self::InProgress,
            SnapshotKnownState::Published => Self::Published,
            SnapshotKnownState::Installed => Self::Installed,
            SnapshotKnownState::Blocked => Self::Blocked,
        }
    }
}

impl From<SnapshotState> for SnapshotKnownState {
    fn from(state: SnapshotState) -> Self {
        match state {
            SnapshotState::None => Self::None,
            SnapshotState::InProgress => Self::InProgress,
            SnapshotState::Published => Self::Published,
            SnapshotState::Installed => Self::Installed,
            SnapshotState::Blocked => Self::Blocked,
        }
    }
}

impl From<SnapshotKnownFile> for SnapshotStatus {
    fn from(file: SnapshotKnownFile) -> Self {
        Self {
            state: file.state.into(),
            taken_at_ms: file.taken_at_ms,
            files: file.files,
            bytes: file.bytes,
            relay: file.relay,
            manifest_sha256: file.manifest_sha256,
            through_seq: file.through_seq,
            snapshot_seq: file.snapshot_seq,
            streams: file.streams,
            message: file.message,
        }
    }
}

impl From<&SnapshotStatus> for SnapshotKnownFile {
    fn from(status: &SnapshotStatus) -> Self {
        Self {
            state: status.state.into(),
            taken_at_ms: status.taken_at_ms,
            files: status.files,
            bytes: status.bytes,
            relay: status.relay.clone(),
            manifest_sha256: status.manifest_sha256.clone(),
            through_seq: status.through_seq,
            snapshot_seq: status.snapshot_seq,
            streams: status.streams,
            message: status.message.clone(),
        }
    }
}

impl From<ReclaimLastFile> for ReclaimStatus {
    fn from(file: ReclaimLastFile) -> Self {
        Self {
            swept_at_ms: file.swept_at_ms,
            snapshot_seq: file.snapshot_seq,
            snapshot_files: file.snapshot_files,
            snapshot_bytes: file.snapshot_bytes,
            snapshot_blobs: file.snapshot_blobs,
            snapshot_blob_bytes: file.snapshot_blob_bytes,
            manifest_bytes: file.manifest_bytes,
            named_files: file.named_files,
            named_bytes: file.named_bytes,
            missing_files: file.missing_files,
            entries: file.entries,
            entry_bytes: file.entry_bytes,
            cloud_files: file.cloud_files,
            cloud_bytes: file.cloud_bytes,
            dropped_files: file.dropped_files,
            released_bytes: file.released_bytes,
            message: file.message,
        }
    }
}

impl From<&ReclaimStatus> for ReclaimLastFile {
    fn from(status: &ReclaimStatus) -> Self {
        Self {
            swept_at_ms: status.swept_at_ms,
            snapshot_seq: status.snapshot_seq,
            snapshot_files: status.snapshot_files,
            snapshot_bytes: status.snapshot_bytes,
            snapshot_blobs: status.snapshot_blobs,
            snapshot_blob_bytes: status.snapshot_blob_bytes,
            manifest_bytes: status.manifest_bytes,
            named_files: status.named_files,
            named_bytes: status.named_bytes,
            missing_files: status.missing_files,
            entries: status.entries,
            entry_bytes: status.entry_bytes,
            cloud_files: status.cloud_files,
            cloud_bytes: status.cloud_bytes,
            dropped_files: status.dropped_files,
            released_bytes: status.released_bytes,
            message: status.message.clone(),
        }
    }
}

impl From<CloudUsageCountsFile> for CloudUsage {
    fn from(file: CloudUsageCountsFile) -> Self {
        Self {
            entries: file.entries,
            entry_bytes: file.entry_bytes,
            blobs: file.blobs,
            blob_bytes: file.blob_bytes,
            released_entries: file.released_entries,
            released_bytes: file.released_bytes,
            released_blobs: file.released_blobs,
            released_blob_bytes: file.released_blob_bytes,
            unconfirmed_blobs: file.unconfirmed_blobs,
            unconfirmed_blob_bytes: file.unconfirmed_blob_bytes,
            since_ms: file.since_ms,
            complete: file.complete,
        }
    }
}
