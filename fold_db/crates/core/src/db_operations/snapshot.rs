//! Snapshot capture and first-snapshot prearm wrappers on [`DbOperations`].

use super::DbOperations;
use crate::storage::disk_pack::snapshot::DatabaseSnapshot;
use crate::storage::error::StorageResult;

impl DbOperations {
    /// Capture native files and the verified bytes of local file references.
    pub async fn capture_synced_snapshot(&self) -> StorageResult<Option<DatabaseSnapshot>> {
        self.runtime
            .capture_synced_snapshot(self.record_store.node_key.clone())
            .await
    }

    /// Pin the record and file roots without rereading external files. Callers
    /// must resolve every live file reference before publishing this cut.
    pub async fn capture_synced_snapshot_for_refs(
        &self,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        self.runtime
            .capture_synced_snapshot_for_refs(self.record_store.node_key.clone())
            .await
    }

    /// Preserve the files of a home that held data before it began to capture writes, as the
    /// cut of its first snapshot. See [`crate::storage::disk_pack::PackRuntime::begin_first_snapshot`].
    pub async fn begin_first_snapshot(&self, live: bool) -> StorageResult<()> {
        self.runtime
            .begin_first_snapshot(self.record_store.node_key.clone(), live)
            .await
    }

    /// Re-cut the preserved first snapshot from the live settled store and clear unsent spool
    /// entries baked into it. See [`crate::storage::disk_pack::PackRuntime::recut_initial_snapshot`].
    pub async fn recut_initial_snapshot(&self) -> StorageResult<bool> {
        self.runtime
            .recut_initial_snapshot(self.record_store.node_key.clone())
            .await
    }

    /// Open the preserved cut of the first snapshot. See [`crate::storage::disk_pack::PackRuntime::capture_initial_snapshot`].
    pub async fn capture_initial_snapshot(&self) -> StorageResult<Option<DatabaseSnapshot>> {
        self.runtime
            .capture_initial_snapshot(self.record_store.node_key.clone())
            .await
    }
}
