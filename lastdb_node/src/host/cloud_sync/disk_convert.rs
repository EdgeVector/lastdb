//! Explicit conversions between HTTP status types (`GET /api/status`) and
//! versioned on-disk DTOs (`contracts/disk_format::dto_sync`).

use disk_format::dto_sync::{
    AsyncOpResultFile, CloudUsageCountsFile, ReclaimLastFile, SnapshotKnownFile,
    SnapshotKnownState, SnapshotReportFile,
};

use super::types::{CloudUsage, ReclaimStatus, SnapshotState, SnapshotStatus};

pub(crate) fn snapshot_state_from_disk(state: SnapshotKnownState) -> SnapshotState {
    match state {
        SnapshotKnownState::None => SnapshotState::None,
        SnapshotKnownState::InProgress => SnapshotState::InProgress,
        SnapshotKnownState::Published => SnapshotState::Published,
        SnapshotKnownState::Installed => SnapshotState::Installed,
        SnapshotKnownState::Blocked => SnapshotState::Blocked,
    }
}

pub(crate) fn snapshot_state_to_disk(state: SnapshotState) -> SnapshotKnownState {
    match state {
        SnapshotState::None => SnapshotKnownState::None,
        SnapshotState::InProgress => SnapshotKnownState::InProgress,
        SnapshotState::Published => SnapshotKnownState::Published,
        SnapshotState::Installed => SnapshotKnownState::Installed,
        SnapshotState::Blocked => SnapshotKnownState::Blocked,
    }
}

pub(crate) fn snapshot_from_disk(file: SnapshotKnownFile) -> SnapshotStatus {
    SnapshotStatus {
        state: snapshot_state_from_disk(file.state),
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

pub(crate) fn snapshot_to_disk(status: &SnapshotStatus) -> SnapshotKnownFile {
    SnapshotKnownFile {
        state: snapshot_state_to_disk(status.state),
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

pub(crate) fn reclaim_from_disk(file: ReclaimLastFile) -> ReclaimStatus {
    ReclaimStatus {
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

pub(crate) fn reclaim_to_disk(status: &ReclaimStatus) -> ReclaimLastFile {
    ReclaimLastFile {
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

pub(crate) fn usage_from_disk(file: &CloudUsageCountsFile) -> CloudUsage {
    CloudUsage {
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

/// A report the result file of a snapshot or sweep request can hold.
pub(crate) trait AsyncReport {
    /// The result file of the request `request` that this report answers.
    fn result(&self, request: &str) -> AsyncOpResultFile;
}

impl AsyncReport for SnapshotReportFile {
    fn result(&self, request: &str) -> AsyncOpResultFile {
        AsyncOpResultFile::Snapshot {
            request: request.to_owned(),
            report: self.clone(),
        }
    }
}

impl AsyncReport for ReclaimLastFile {
    fn result(&self, request: &str) -> AsyncOpResultFile {
        AsyncOpResultFile::Reclaim {
            request: request.to_owned(),
            report: Box::new(self.clone()),
        }
    }
}

/// The report a `GET /api/backup/snapshot` reply carries for a stored result file.
pub(crate) fn report_from_disk(file: AsyncOpResultFile) -> lastdb_api::BackupReport {
    match file {
        AsyncOpResultFile::Snapshot { request, report } => {
            lastdb_api::BackupReport::Snapshot(lastdb_api::BackupSnapshotReport {
                request,
                snapshot_seq: report.snapshot_seq,
                files: report.files as u64,
                snapshot_bytes: report.snapshot_bytes,
                uploaded_files: report.uploaded_files as u64,
                uploaded_bytes: report.uploaded_bytes,
                streams: report.streams as u64,
                capture_ms: report.capture_ms,
                upload_ms: report.upload_ms,
            })
        }
        AsyncOpResultFile::Reclaim { request, report } => {
            lastdb_api::BackupReport::Reclaim(lastdb_api::BackupReclaimReport {
                request,
                swept_at_ms: report.swept_at_ms,
                snapshot_seq: report.snapshot_seq,
                snapshot_files: report.snapshot_files,
                snapshot_bytes: report.snapshot_bytes,
                snapshot_blobs: report.snapshot_blobs,
                snapshot_blob_bytes: report.snapshot_blob_bytes,
                manifest_bytes: report.manifest_bytes,
                named_files: report.named_files,
                named_bytes: report.named_bytes,
                missing_files: report.missing_files,
                entries: report.entries,
                entry_bytes: report.entry_bytes,
                cloud_files: report.cloud_files,
                cloud_bytes: report.cloud_bytes,
                dropped_files: report.dropped_files,
                released_bytes: report.released_bytes,
                message: report.message,
            })
        }
    }
}
