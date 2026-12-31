//! Capture the matching main and file roots at one durable write boundary.
//!
//! The write gate keeps pinned roots and stream heads consistent. A head
//! covers only the writes present in this cut. A routine snapshot holds the gate only to
//! set the state aside (`synced_cut`).

use super::accepted;
use crate::storage::disk_pack::{
    admit, map, physical::V2Home, PackRuntime, CAS_DIR, LAYOUT_FILE, RUN_DIR,
};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::metadata::{Metadata, ReplayStreamHead};
use crate::storage::format::METADATA_NAMESPACE;
use lastdb_model::kind_partition::exact_prefix_bounds;
use laststore::disk_run::home::{RunHome, RunRoot, RunSnapshot};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[path = "file_rows.rs"]
mod file_rows;
#[path = "live_file_refs.rs"]
mod live_file_refs;
#[path = "synced_cut.rs"]
mod synced_cut;
pub use file_rows::{open_file_row, seal_file_row, FileStoreBuilder};
pub use live_file_refs::LiveFileRef;

/// The first snapshot of a home that held data before it began to capture is still to come.
fn awaits_first_snapshot(status: accepted::Status) -> bool {
    !status.gap && status.snapshot_required && status.head == 0
}

/// Prefix of each device stream head row.
const HEAD_PREFIX: &str = disk_format::kv::REPLAY_HEAD_PREFIX;
/// A snapshot lists every stream it covers in one signed entry, so the number is bounded.
const MAX_STREAMS: usize = 1024;

/// The database and file storage captured at one write boundary.
pub struct DatabaseSnapshot {
    /// Combined main and file frontier included in the frozen files.
    pub native_frontier: u64,
    /// The head row of every device stream the frozen files hold, by stream name
    /// (`<node key hex>:<device id hex>`). Read at the same boundary as the files.
    pub heads: Vec<(String, ReplayStreamHead)>,
    marker: File,
    main: RunSnapshot,
    record_view: (Arc<RunHome>, RunRoot),
    files: RunSnapshot,
    omitted: std::sync::OnceLock<std::collections::BTreeMap<String, LiveFileRef>>,
    files_root: PathBuf,
    _files_stage: Option<super::files::Stage>,
}

impl PackRuntime {
    /// Start a separate author stream on a newly restored device. The installed
    /// files carry the author stream of the device that took the snapshot. Its device-local
    /// rows are removed first (`disk_format::snapshot::RowGroup::DeviceLocal`).
    ///
    /// `own` is the stream this device signed in the store that the installed files replace.
    /// The spool then holds its confirmed position and its unsent entries again, and the chain
    /// row names its newest entry, so the next captured write follows that entry. The chain row
    /// is written after the spool: until it is, a captured write finds a spool that does not end
    /// where the head rows say, and is refused.
    pub async fn adopt_restored_snapshot(
        self: &Arc<Self>,
        own: Option<accepted::OwnStream>,
    ) -> StorageResult<()> {
        Metadata::reset_device_local(self).await?;
        let runtime = Arc::clone(self);
        self.replay_accepted(async {
            crate::storage::disk_pack::transaction::scope(
                runtime,
                Metadata::fork_restored_author(self),
            )
            .await
        })
        .await?;
        self.flush_native().await?;
        crate::storage::local_file_ref::clear_cache(self);
        let frontier = self.physical.current_root().frontier();
        let head = own.as_ref().map(|own| own.head.clone());
        self.reset_accepted(frontier, own)
            .await
            .map_err(|e| StorageError::invalid(format!("restore spool reset: {e:?}")))?;
        let Some(head) = head else {
            return Ok(());
        };
        let runtime = Arc::clone(self);
        self.replay_accepted(async {
            crate::storage::disk_pack::transaction::scope(
                runtime,
                Metadata::continue_restored_stream(self, &head),
            )
            .await
        })
        .await?;
        self.flush_native().await?;
        Ok(())
    }

    /// Record that a home held data before it began to capture writes. Call it once at boot,
    /// before any write is accepted. It does nothing for a home that captured from its birth,
    /// for a restore, and once a write is in the spool.
    ///
    /// The first snapshot is a cut of the live store, which holds the earlier data.
    pub async fn begin_first_snapshot(self: &Arc<Self>) -> StorageResult<()> {
        let Some(log) = &self.accepted else {
            return Ok(());
        };
        if self.fresh_initialization_pending() || !awaits_first_snapshot(log.status()) {
            return Ok(());
        }
        let held = self.physical.current_root().frontiers().total;
        self.note_accepted_snapshot(held)
            .await
            .map_err(accepted::storage)
    }

    /// Seal the commit log and finish pending merges on both the main and file run homes, so a
    /// snapshot holds the runs this home keeps. Without it a later merge shrinks the local files
    /// below what the relay holds.
    pub(in crate::storage) fn settle_runs(&self) -> StorageResult<()> {
        const MAX_STEPS: usize = 64;
        let cas_policy = laststore::space::SpacePolicy::default();
        for (home, policy) in [
            (&self.physical.home, &self.space_policy),
            (&self.physical.cas, &cas_policy),
        ] {
            home.seal_log().map_err(map)?;
            for _ in 0..MAX_STEPS {
                if !home.needs_merge() || !home.merge_step_with_space(policy).map_err(map)? {
                    break;
                }
                self.adopt_merged_root()?;
            }
        }
        Ok(())
    }

    /// Every head row of the store, in key order.
    pub async fn stream_head_rows(
        self: &Arc<Self>,
    ) -> StorageResult<Vec<(String, ReplayStreamHead)>> {
        let store = self.open_store(METADATA_NAMESPACE);
        let (start, end) = exact_prefix_bounds(HEAD_PREFIX);
        let rows = store
            .scan_range_paged(start.as_bytes(), end.as_bytes(), MAX_STREAMS + 1)
            .await?;
        if rows.len() > MAX_STREAMS {
            return Err(StorageError::invalid(
                "the store holds more device streams than a snapshot can name",
            ));
        }
        rows.into_iter()
            .map(|(key, value)| {
                let key = String::from_utf8(key)
                    .map_err(|_| StorageError::invalid("a stream head row has a bad key"))?;
                head_row(&key, &value)
            })
            .collect()
    }
}

fn head_row(key: &str, value: &[u8]) -> StorageResult<(String, ReplayStreamHead)> {
    let stream = key
        .strip_prefix(HEAD_PREFIX)
        .ok_or_else(|| StorageError::invalid("a stream head row has a bad key"))?;
    let head = serde_json::from_slice(value)
        .map_err(|_| StorageError::invalid("a stream head row is invalid"))?;
    Ok((stream.to_owned(), head))
}

fn open_marker(physical: &V2Home) -> StorageResult<File> {
    let parent = physical
        .path()
        .parent()
        .ok_or_else(|| StorageError::invalid("database snapshot root"))?;
    Ok(admit::open_nofollow_read(&parent.join(LAYOUT_FILE))?)
}

impl DatabaseSnapshot {
    /// List the exact original file paths and sizes.
    pub fn files(&self) -> StorageResult<Vec<(PathBuf, u64)>> {
        let mut files = vec![(LAYOUT_FILE.into(), self.marker.metadata()?.len())];
        for (name, root) in [(RUN_DIR, &self.main), (CAS_DIR, &self.files)] {
            files.extend(
                root.files()
                    .map_err(map)?
                    .into_iter()
                    .map(|(path, bytes)| (Path::new(name).join(path), bytes)),
            );
        }
        Ok(files)
    }

    /// Open a file held by this capture.
    pub fn open_file(&self, path: &Path) -> StorageResult<File> {
        if path == Path::new(LAYOUT_FILE) {
            Ok(os_compat::duplicate(&self.marker, &self.files_root)?)
        } else if let Ok(relative) = path.strip_prefix(RUN_DIR) {
            self.main.open_file(relative).map_err(map)
        } else if let Ok(relative) = path.strip_prefix(CAS_DIR) {
            self.files.open_file(relative).map_err(map)
        } else {
            Err(StorageError::invalid(
                "database snapshot file is outside its roots",
            ))
        }
    }
}
