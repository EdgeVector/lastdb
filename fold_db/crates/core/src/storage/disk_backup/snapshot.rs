//! Capture the matching main and file roots at one durable write boundary.
//!
//! The capture holds the write gate, so no commit starts or finishes while the
//! roots are pinned and the head rows of the device streams are read. That is
//! what makes the cut exact: every write the roots hold has its head row, and
//! every head row names only writes that the roots hold.

use super::{accepted, prearm};
use crate::storage::disk_pack::{
    admit, cas_delete, map, physical::V2Home, run_blocking, PackRuntime, CAS_DIR, LAYOUT_FILE,
    RUN_DIR,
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
pub use file_rows::{open_file_row, seal_file_row, FileStoreBuilder};
pub use live_file_refs::LiveFileRef;

/// The first snapshot of a home that held data before it began to capture is still to come.
fn awaits_first_snapshot(status: accepted::Status) -> bool {
    !status.gap && status.snapshot_required && status.head == 0
}

/// The row prefix of the head row of one device stream. The rest of the key
/// names the stream.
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
    initial_cas: Option<(Arc<RunHome>, RunRoot)>,
    files: RunSnapshot,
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

    /// Preserve a home that held data before it began to capture writes, as the cut of its
    /// first snapshot. Call it once at boot, before any write is accepted. It does nothing for
    /// a home that captured from its birth, for a restore, and once a write is in the spool.
    ///
    /// The cut is taken under the write gate with the spool empty, so every later write is in
    /// the spool and none is in the cut twice.
    pub async fn begin_first_snapshot(
        self: &Arc<Self>,
        key: zeroize::Zeroizing<[u8; 32]>,
    ) -> StorageResult<()> {
        let Some(log) = &self.accepted else {
            return Ok(());
        };
        let status = log.status();
        if !status.gap && !status.snapshot_required {
            // Nothing is owed. A cut left by a kill between the accepted first snapshot and
            // its removal is removed now.
            return prearm::release(&self.physical);
        }
        if self.fresh_initialization_pending() {
            return Ok(());
        }
        let interrupted_recut = log.is_unstarted_initial()
            && !prearm::has_ready(&self.physical)
            && (status.head > 0 || status.gap);
        if !awaits_first_snapshot(status) && !interrupted_recut {
            return Ok(());
        }
        self.flush_native().await?;
        let _write = self.enter_write().await;
        let runtime = Arc::clone(self);
        run_blocking(move || {
            let Some(log) = &runtime.accepted else {
                return Ok(());
            };
            if awaits_first_snapshot(log.status()) {
                return prearm::stage_and_pin(&runtime, log, &key);
            }
            if log.is_unstarted_initial() && !prearm::has_ready(&runtime.physical) {
                return prearm::recut_and_pin(&runtime, log, &key);
            }
            Err(StorageError::invalid(
                "a write was captured before the first snapshot was preserved",
            ))
        })
        .await
    }

    /// Pin both native publications after the local upload queue drains.
    /// `None` means a local edit still needs to be published in the log.
    async fn capture_synced_snapshot_inner(
        self: &Arc<Self>,
        key: zeroize::Zeroizing<[u8; 32]>,
        for_refs: bool,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        // Settle first without blocking writers, then again under the write gate, where only
        // the commits of that short window remain.
        let runtime = Arc::clone(self);
        run_blocking(move || runtime.settle_runs()).await?;
        let _write = self.enter_write().await;
        if self.requires_recovery() {
            return Err(StorageError::invalid(
                "database snapshot requires a healthy writer",
            ));
        }
        let accepted = self.accepted_status();
        if !self.captures_accepted() || accepted.gap {
            return Err(StorageError::invalid(
                "snapshot needs intact local write capture",
            ));
        }
        if accepted.snapshot_required {
            return Err(StorageError::invalid(
                "the first snapshot of this home comes from its preserved cut",
            ));
        }
        if accepted.acked != accepted.head {
            return Ok(None);
        }
        cas_delete::require_clear(&self.physical)?;
        let heads = self.stream_head_rows().await?;
        let runtime = Arc::clone(self);
        run_blocking(move || {
            runtime.settle_runs()?;
            // Commits acknowledge after an ordered write. The files of a snapshot leave this
            // machine, so the drive is flushed to the medium first.
            laststore::flush_drive(runtime.physical.path()).map_err(map)?;
            let _references = crate::storage::local_file_ref::catalog_lock(&runtime)?;
            let mut cut = DatabaseSnapshot::from_roots(&runtime.physical, heads)?;
            // Synced snapshots may already have cloud-only attachments.
            cut.initial_cas = None;
            if for_refs {
                return Ok(Some(cut));
            }
            cut.with_local_files(&runtime.physical, &key).map(Some)
        })
        .await
    }

    /// Seal the commit log and finish pending merges on both the main and file run homes, so a
    /// snapshot holds the runs this home keeps. Without it a later merge shrinks the local files
    /// below what the relay holds.
    pub(super) fn settle_runs(&self) -> StorageResult<()> {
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

    /// Settle both run homes, replace the preserved first-snapshot cut with the live files, and
    /// clear the unsent local spool entries now baked into that cut. The caller must first verify
    /// that the relay holds no device streams or stream-covering snapshot yet.
    pub async fn recut_initial_snapshot(
        self: &Arc<Self>,
        key: zeroize::Zeroizing<[u8; 32]>,
    ) -> StorageResult<bool> {
        let runtime = Arc::clone(self);
        run_blocking(move || runtime.settle_runs()).await?;
        let _write = self.enter_write().await;
        if self.requires_recovery() {
            return Err(StorageError::invalid(
                "database snapshot requires a healthy writer",
            ));
        }
        let Some(log) = &self.accepted else {
            return Ok(false);
        };
        if !log.is_unstarted_initial() {
            return Ok(false);
        }
        let runtime = Arc::clone(self);
        run_blocking(move || {
            let Some(log) = &runtime.accepted else {
                return Ok(false);
            };
            if !log.is_unstarted_initial() {
                return Ok(false);
            }
            prearm::recut_and_pin(&runtime, log, &key)?;
            Ok(true)
        })
        .await
    }

    /// Open the files preserved by [`Self::begin_first_snapshot`]. `None` when this home needs
    /// no first snapshot or has lost its cut. The caller must check that the relay holds no
    /// snapshot of this owner yet.
    pub async fn capture_initial_snapshot(
        self: &Arc<Self>,
        key: zeroize::Zeroizing<[u8; 32]>,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        let _write = self.enter_write().await;
        let status = self.accepted_status();
        if self.requires_recovery() || status.gap || !status.snapshot_required || status.acked != 0
        {
            return Ok(None);
        }
        let runtime = Arc::clone(self);
        let snapshot = run_blocking(move || {
            let Some(cut) = prearm::open(&runtime.physical, &key)? else {
                return Ok(None);
            };
            laststore::flush_drive(runtime.physical.path()).map_err(map)?;
            Ok(Some(cut))
        })
        .await?;
        if snapshot
            .as_ref()
            .is_some_and(|cut| cut.native_frontier != status.opened_frontier)
        {
            return Err(StorageError::invalid(
                "initial snapshot does not match the capture frontier",
            ));
        }
        Ok(snapshot)
    }

    /// Remove the local first-snapshot cut after its snapshot entry was accepted.
    pub fn release_initial_snapshot(&self) -> StorageResult<()> {
        if self.accepted_status().snapshot_required {
            return Err(StorageError::invalid("initial snapshot is still required"));
        }
        prearm::release(&self.physical)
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
                let stream = key
                    .strip_prefix(HEAD_PREFIX)
                    .ok_or_else(|| StorageError::invalid("a stream head row has a bad key"))?;
                let head = serde_json::from_slice(&value)
                    .map_err(|_| StorageError::invalid("a stream head row is invalid"))?;
                Ok((stream.to_owned(), head))
            })
            .collect()
    }
}

impl DatabaseSnapshot {
    pub(super) fn from_roots(
        physical: &V2Home,
        heads: Vec<(String, ReplayStreamHead)>,
    ) -> StorageResult<Self> {
        let parent = physical
            .path()
            .parent()
            .ok_or_else(|| StorageError::invalid("database snapshot root"))?;
        let marker = admit::open_nofollow_read(&parent.join(LAYOUT_FILE))?;
        Ok(Self {
            native_frontier: physical.current_root().frontier(),
            heads,
            marker,
            main: physical.home.snapshot().map_err(map)?,
            record_view: (Arc::clone(&physical.home), physical.home.current_root()),
            files: physical.cas.snapshot().map_err(map)?,
            initial_cas: Some((Arc::clone(&physical.cas), physical.cas.current_root())),
            files_root: physical.cas.path().to_path_buf(),
            _files_stage: None,
        })
    }

    pub(super) fn with_local_files(
        mut self,
        physical: &V2Home,
        key: &[u8; 32],
    ) -> StorageResult<Self> {
        if let Some((files, stage)) = super::files::capture(physical, &self.files, key)? {
            self.files = files;
            self.files_root = stage.path().to_path_buf();
            self._files_stage = Some(stage);
        }
        Ok(self)
    }

    pub(super) fn source_path(&self, data: &Path, relative: &Path) -> PathBuf {
        match relative.strip_prefix(CAS_DIR) {
            Ok(file) => self.files_root.join(file),
            Err(_) => data.join(relative),
        }
    }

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
            Ok(self.marker.try_clone()?)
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
