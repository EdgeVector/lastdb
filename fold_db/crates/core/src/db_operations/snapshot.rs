//! Snapshot capture wrappers on [`DbOperations`].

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

    /// Record that a home held data before it began to capture writes. See
    /// [`crate::storage::disk_pack::PackRuntime::begin_first_snapshot`].
    pub async fn begin_first_snapshot(&self) -> StorageResult<()> {
        self.runtime.begin_first_snapshot().await
    }
}
