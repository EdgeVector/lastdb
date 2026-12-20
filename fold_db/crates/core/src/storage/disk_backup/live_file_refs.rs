//! File membership comes from the records pinned with the snapshot. A
//! restored device may hold none of the referenced attachment bytes.

use super::{DatabaseSnapshot, FileStoreBuilder, PackRuntime, StorageResult};
use crate::storage::current_keys::{self, families::record_file_path};
use crate::storage::format::{metadata, MAIN_NAMESPACE, RECORDS_COLLECTION};
use lastdb_model::kind_partition::exact_prefix_bounds;
use lastdb_model::record_space::RECORD_PREFIX;
use lastdb_model::record_value::{FileMarker, StoredRecord};
use laststore::disk_run::home::{ReadBudget, RunHome, RunRoot};
use std::sync::Arc;
use zeroize::Zeroizing;

// A 16 MiB attachment index holds fewer than this many rows even if
// every record references the same blob. Each row includes the full
// native file key and two 64-character digests. Bound labels and stamps
// separately as those may contain data the index does not need.
pub(super) const MAX_REFERENCE_BYTES: usize = 16 << 20;
const MAX_REFERENCES: usize = MAX_REFERENCE_BYTES / 256;

/// One live attachment and its signed write, if it has one.
#[derive(Clone)]
pub struct LiveFileRef {
    pub path: String,
    pub marker: FileMarker,
    pub stamp: Option<metadata::ReplayStamp>,
}

impl PackRuntime {
    /// Pin a complete native publication, including linked file bytes.
    pub async fn capture_synced_snapshot(
        self: &Arc<Self>,
        key: Zeroizing<[u8; 32]>,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        self.capture_synced_snapshot_inner(key, false).await
    }

    /// Skip local link materialization when publishing from authenticated
    /// references. If a link cannot be resolved, take a fresh ordinary cut.
    pub async fn capture_synced_snapshot_for_refs(
        self: &Arc<Self>,
        key: Zeroizing<[u8; 32]>,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        self.capture_synced_snapshot_inner(key, true).await
    }
}

impl DatabaseSnapshot {
    /// Sorted by native file key. A preserved first snapshot returns None
    /// only after checking that its staged sealed rows are complete.
    /// On a synced cut every returned path needs a verified source, including
    /// paths with no local file row or signed write.
    pub fn live_file_refs(&self) -> Result<Option<Vec<LiveFileRef>>, String> {
        let (home, root) = &self.record_view;
        let rows = live_rows(home, root)?;
        if let Some((files, pinned)) = &self.initial_cas {
            // Prearm reopens the preserved main and file homes together. A
            // device missing its local sync history might still have records
            // whose bytes were never downloaded. Never seed from such a cut.
            super::file_rows::verify_initial(files, pinned, &rows)?;
            return Ok(None);
        }
        let stamps = self.file_stamps(&rows)?;
        if stamps.len() != rows.len() {
            return Err("incomplete snapshot file metadata".into());
        }
        Ok(Some(
            rows.into_iter()
                .zip(stamps)
                .map(|((path, marker), stamp)| LiveFileRef {
                    path,
                    marker,
                    stamp,
                })
                .collect(),
        ))
    }
}

fn live_rows(home: &RunHome, root: &RunRoot) -> Result<Vec<(String, FileMarker)>, String> {
    let (mut start, end) = exact_prefix_bounds(RECORD_PREFIX);
    let mut rows = Vec::new();
    let mut remaining = MAX_REFERENCE_BYTES;
    loop {
        let mut read = home.read_root(root, ReadBudget::new(48 << 20, 4096));
        let mut cursor = read
            .administrative_range(RECORDS_COLLECTION, start.as_bytes(), end.as_bytes())
            .map_err(|error| error.to_string())?;
        let page = cursor
            .next_page_yielding(4096, 0, 1)
            .map_err(|error| error.to_string())?;
        let resume = page
            .resume
            .or_else(|| page.records.last().map(|(key, _)| key.clone()));
        for (key, bytes) in page.records {
            let record = StoredRecord::decode(&bytes)
                .map_err(|_| "invalid record in snapshot attachment inventory")?;
            // StoredRecord::decode checks that marker and version occur together.
            let (Some(marker), Some(version)) = (record.file, record.file_version) else {
                continue;
            };
            current_keys::validate(MAIN_NAMESPACE, key.as_bytes()).map_err(|e| e.to_string())?;
            let path = record_file_path(&key, &version).map_err(|e| e.to_string())?;
            if !FileStoreBuilder::supports_path(&path)
                || marker.size_bytes > crate::storage::MAX_RECORD_FILE_BYTES
            {
                return Err("invalid live attachment in snapshot".into());
            }
            if rows.len() >= MAX_REFERENCES {
                return Err("too many snapshot attachment references".into());
            }
            remaining = remaining
                .checked_sub(marker.name.as_ref().map_or(0, String::len))
                .and_then(|n| n.checked_sub(marker.media_type.as_ref().map_or(0, String::len)))
                .ok_or("snapshot file labels exceed their size limit")?;
            rows.push((path, marker));
        }
        if page.exhausted {
            break;
        }
        // A page consisting entirely of tombstones can still make progress.
        let next = resume.ok_or("incomplete snapshot record scan")?;
        if next < start || next >= end {
            return Err("invalid snapshot record cursor".into());
        }
        start = next;
        start.push('\0');
    }
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err("duplicate live file key in snapshot".into());
    }
    Ok(rows)
}
