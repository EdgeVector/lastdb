//! Explicit conversions between HTTP status types (`GET /api/v2/status`) and
//! versioned on-disk DTOs (`contracts/disk_format::dto_sync`).

use disk_format::dto_sync::{
    AsyncOpResultFile, CloudUsageCountsFile, SnapshotKnownFile, SnapshotKnownState,
    SnapshotReportFile,
};

use super::types::{CloudUsage, SnapshotState, SnapshotStatus};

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
        // This node writes only the states it knows; it never holds Unknown.
        SnapshotState::None | SnapshotState::Unknown => SnapshotKnownState::None,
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
        manifest_blob_id: file.manifest_blob_id,
        last_seq: file.last_seq,
        seq: file.seq,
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
        manifest_blob_id: status.manifest_blob_id.clone(),
        last_seq: status.last_seq,
        seq: status.seq,
        streams: status.streams,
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

/// The report a `GET /api/v2/backup/snapshot` reply carries for a stored result file.
pub(crate) fn report_from_disk(file: AsyncOpResultFile) -> lastdb_api::BackupReport {
    match file {
        AsyncOpResultFile::Snapshot { request, report } => {
            lastdb_api::BackupReport::Snapshot(lastdb_api::BackupSnapshotReport {
                request,
                seq: report.seq,
                files: report.files as u64,
                snapshot_bytes: report.snapshot_bytes,
                uploaded_files: report.uploaded_files as u64,
                uploaded_bytes: report.uploaded_bytes,
                streams: report.streams as u64,
                capture_ms: report.capture_ms,
                upload_ms: report.upload_ms,
            })
        }
        AsyncOpResultFile::Sweep { request, report } => {
            lastdb_api::BackupReport::Sweep(lastdb_api::BackupSweepReport {
                request,
                swept_at_ms: report.swept_at_ms,
                seq: report.seq,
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
