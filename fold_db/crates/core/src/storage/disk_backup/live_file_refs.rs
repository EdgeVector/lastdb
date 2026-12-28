//! File membership comes from the records pinned with the snapshot. A
//! restored device may hold none of the referenced attachment bytes.

use super::{DatabaseSnapshot, FileStoreBuilder, PackRuntime, StorageResult};
use crate::schema::types::KeyValue;
use crate::storage::current_keys::{self, families::record_file_path};
use crate::storage::disk_pack::{self, native_routing, run_node, RUN_DIR};
use crate::storage::format::{metadata, MAIN_NAMESPACE, METADATA_NAMESPACE, RECORDS_COLLECTION};
use lastdb_model::kind_partition::exact_prefix_bounds;
use lastdb_model::record_space::RECORD_PREFIX;
use lastdb_model::record_value::{FileMarker, StoredRecord};
use laststore::disk_run::home::{ReadBudget, RunHome, RunRead, RunRoot};
use std::path::PathBuf;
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
    pub space: String,
    pub key: KeyValue,
    pub revision: String,
    pub marker: FileMarker,
    pub stamp: Option<metadata::ReplayStamp>,
    /// Local-only source captured with this exact file version on initial enrollment.
    pub original: Option<PathBuf>,
}

impl LiveFileRef {
    #[must_use]
    pub fn belongs_to(&self, schema: &str) -> bool {
        self.space == lastdb_model::record_space::record_space_uuid(schema)
    }
}

impl PackRuntime {
    /// Read every live file marker, including missing files, and its source
    /// from one published root. No snapshot, flush or write gate is needed.
    pub fn retirement_file_refs(&self, frontier: u64) -> Result<Vec<LiveFileRef>, String> {
        let home = &self.physical.home;
        let root = self
            .view
            .try_read()
            .map_err(|_| "busy file inventory")?
            .root
            .clone();
        if self.requires_recovery() || root.frontier() != frontier {
            return Err("file inventory changed before cleanup".into());
        }
        let rows = live_rows(home, &root.main)?;
        let stamps = DatabaseSnapshot::file_stamps_at(home, &root.main, &rows)?;
        if rows.len() != stamps.len() {
            return Err("incomplete local file metadata".into());
        }
        Ok(rows
            .into_iter()
            .zip(stamps)
            .map(|((_, mut item), stamp)| {
                item.stamp = stamp;
                item
            })
            .collect())
    }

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
    /// The home marker is local and absent from a snapshot. Inspect the
    /// authenticated records in a still-private, unopened restore, including
    /// when every file was marked missing and no attachment index exists.
    pub fn protect_restored_files(data: &std::path::Path, key: &[u8; 32]) -> Result<(), String> {
        run_node::admit_restored(data, key).map_err(|e| e.to_string())?;
        let root = data.join(RUN_DIR);
        let key = run_node::home_key(key);
        let home = RunHome::open(&root, &key).map_err(|e| e.to_string())?;
        metadata::replace_restored_author(&home).map_err(|e| e.to_string())?;
        drop(home);
        let open = |budget| RunRead::open_existing(&root, &key, budget).map_err(|e| e.to_string());
        // Inspect the persisted file winner before resolving it into the
        // upload it points to. The marker itself never travels in a snapshot.
        let repaired = scan_prefix(
            native_routing::collection_for_namespace(METADATA_NAMESPACE),
            metadata::FILE_SLOT,
            open,
            |_, bytes| {
                let stamp: metadata::ReplayStamp =
                    serde_json::from_slice(bytes).map_err(|_| "invalid snapshot file winner")?;
                Ok(stamp.has_repair_source())
            },
        )?;
        if repaired {
            disk_pack::require_repaired_file_reader(data).map_err(|e| e.to_string())?;
        } else if scan_records(open, |_, record| {
            Ok(record.file.is_some_and(|file| file.missing))
        })? {
            disk_pack::require_missing_file_reader(data).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// A recut can include the missing status in its records while replacing
    /// the initial spool. Emit each notice once for that exact pinned revision.
    pub fn initial_missing(&self) -> Result<Vec<LiveFileRef>, String> {
        if self.initial_cas.is_none() {
            return Err("missing file notifications require an initial cut".into());
        }
        self.missing_file_refs()
    }

    /// Records with a missing notice can still have a local source on
    /// another device. Keep these separate from the published file index.
    pub fn missing_file_refs(&self) -> Result<Vec<LiveFileRef>, String> {
        let rows = if let Some(items) = self.omitted.get() {
            items
                .iter()
                .map(|(key, item)| (key.clone(), item.clone()))
                .collect()
        } else {
            let (home, root) = &self.record_view;
            let mut rows = live_rows(home, root)?;
            rows.retain(|(_, item)| item.marker.missing);
            rows
        };
        self.references(rows)
    }

    /// Sorted by native file key. A preserved first snapshot returns None
    /// only after checking that its resident sealed rows are complete.
    /// On a synced cut every returned path needs a verified source, including
    /// paths with no local file row or signed write.
    pub fn live_file_refs(&self) -> Result<Option<Vec<LiveFileRef>>, String> {
        let (home, root) = &self.record_view;
        let mut rows = live_rows(home, root)?;
        // Keep any intact local bytes on another replica. A missing notice
        // never grants permission to delete that replica's local original.
        self.omitted.get_or_init(|| {
            rows.iter()
                .filter(|(_, item)| item.marker.missing)
                .cloned()
                .collect()
        });
        rows.retain(|(_, item)| !item.marker.missing);
        if let Some((files, pinned)) = &self.initial_cas {
            if super::file_rows::verify_initial(self, files, pinned, &rows)? {
                return Ok(None);
            }
            // Never invent a source for an unstaged link. Publication must
            // resolve it or issue a conditional update and take a new cut.
        }
        Ok(Some(self.references(rows)?))
    }

    fn references(&self, rows: Vec<(String, LiveFileRef)>) -> Result<Vec<LiveFileRef>, String> {
        let stamps = self.file_stamps(&rows)?;
        if stamps.len() != rows.len() {
            return Err("incomplete snapshot file metadata".into());
        }
        rows.into_iter()
            .zip(stamps)
            .map(|((path, mut item), stamp)| {
                item.stamp = stamp;
                if let Some(entry) = self.originals.get(&path) {
                    let original = PathBuf::from(&entry.path);
                    if !original.is_absolute()
                        || entry.blob_id != item.marker.sha256
                        || entry.size_bytes != item.marker.size_bytes
                    {
                        return Err("the preserved original differs from its file marker".into());
                    }
                    item.original = Some(original);
                }
                Ok(item)
            })
            .collect()
    }
}

// Bound each page independently. A restore reopens the same private
// publication read-only, without doing the cleanup of a normal home open.
fn scan_records(
    page_reader: impl FnMut(ReadBudget) -> Result<RunRead, String>,
    mut visit: impl FnMut(String, StoredRecord) -> Result<bool, String>,
) -> Result<bool, String> {
    scan_prefix(
        RECORDS_COLLECTION,
        RECORD_PREFIX,
        page_reader,
        |key, bytes| {
            let record = StoredRecord::decode(bytes)
                .map_err(|_| "invalid record in snapshot attachment inventory")?;
            visit(key, record)
        },
    )
}

pub(super) fn scan_prefix(
    collection: &str,
    prefix: &str,
    mut page_reader: impl FnMut(ReadBudget) -> Result<RunRead, String>,
    mut visit: impl FnMut(String, &[u8]) -> Result<bool, String>,
) -> Result<bool, String> {
    let (mut start, end) = exact_prefix_bounds(prefix);
    loop {
        let mut read = page_reader(ReadBudget::new(48 << 20, 4096))?;
        let mut cursor = read
            .administrative_range(collection, start.as_bytes(), end.as_bytes())
            .map_err(|error| error.to_string())?;
        let page = cursor
            .next_page_yielding(4096, 0, 1)
            .map_err(|error| error.to_string())?;
        let resume = page
            .resume
            .or_else(|| page.records.last().map(|(key, _)| key.clone()));
        for (key, bytes) in page.records {
            if visit(key, &bytes)? {
                return Ok(true);
            }
        }
        if page.exhausted {
            return Ok(false);
        }
        // A page consisting entirely of tombstones can still make progress.
        let next = resume.ok_or("incomplete snapshot record scan")?;
        if next < start || next >= end {
            return Err("invalid snapshot record cursor".into());
        }
        start = next;
        start.push('\0');
    }
}

fn live_rows(home: &RunHome, root: &RunRoot) -> Result<Vec<(String, LiveFileRef)>, String> {
    let mut rows = Vec::new();
    let mut remaining = MAX_REFERENCE_BYTES;
    scan_records(
        |budget| Ok(home.read_root(root, budget)),
        |key, record| {
            // StoredRecord::decode checks that marker and version occur together.
            let (Some(marker), Some(version)) = (record.file, record.file_version) else {
                return Ok(false);
            };
            current_keys::validate(MAIN_NAMESPACE, key.as_bytes()).map_err(|e| e.to_string())?;
            let path = record_file_path(&key, &version).map_err(|e| e.to_string())?;
            let chunked = record
                .file_chunks
                .as_ref()
                .is_some_and(|chunks| chunks.is_well_formed(marker.size_bytes));
            let limit = if chunked {
                disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES
            } else {
                crate::storage::MAX_RECORD_FILE_BYTES
            };
            if !FileStoreBuilder::supports_path(&path) || marker.size_bytes > limit {
                return Err("invalid live attachment in snapshot".into());
            }
            if rows.len() >= MAX_REFERENCES {
                return Err("too many snapshot attachment references".into());
            }
            remaining = remaining
                .checked_sub(marker.name.as_ref().map_or(0, String::len))
                .and_then(|n| n.checked_sub(marker.media_type.as_ref().map_or(0, String::len)))
                .and_then(|n| n.checked_sub(record.key.hash.as_ref().map_or(0, String::len)))
                .and_then(|n| n.checked_sub(record.key.range.as_ref().map_or(0, String::len)))
                .ok_or("snapshot file labels and keys exceed their size limit")?;
            let space = key
                .strip_prefix(RECORD_PREFIX)
                .and_then(|raw| raw.split_once(':'))
                .ok_or("invalid record address")?
                .0
                .to_owned();
            let revision = lastdb_model::record_value::stamp_revision(&record.stamp);
            rows.push((
                path.clone(),
                LiveFileRef {
                    path,
                    marker,
                    key: record.key,
                    revision,
                    space,
                    stamp: None,
                    original: None,
                },
            ));
            Ok(false)
        },
    )?;
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err("duplicate live file key in snapshot".into());
    }
    Ok(rows)
}
