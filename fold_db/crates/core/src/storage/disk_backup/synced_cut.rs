//! The cut of a routine snapshot. Writers wait only while the state is set aside: no file is
//! written, merged, flushed or copied under the write gate. A caller that needs the upload
//! queue empty first can hold new writes back with `pause_writes`; the cut lets them go on.

use super::{head_row, live_file_refs, open_marker, DatabaseSnapshot, HEAD_PREFIX, MAX_STREAMS};
use crate::storage::disk_backup::files;
use crate::storage::disk_pack::{cas_delete, map, native_routing, run_blocking, PackRuntime};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::metadata::ReplayStreamHead;
use crate::storage::format::METADATA_NAMESPACE;
use crate::storage::local_file_ref;
use laststore::disk_run::home::{RunHome, RunRoot};
use std::sync::Arc;
use zeroize::Zeroizing;

/// How often a cut that meets a running background seal is tried again. The next sync turn
/// tries after that.
const TRIES: usize = 8;

impl PackRuntime {
    /// Pin both native publications after the local upload queue drains.
    /// `None` means a local edit still needs to be published in the log, or that the store was
    /// sealing its log each time. The caller tries again later.
    pub(super) async fn capture_synced_snapshot_inner(
        self: &Arc<Self>,
        key: Zeroizing<[u8; 32]>,
        for_refs: bool,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        for _ in 0..TRIES {
            let runtime = Arc::clone(self);
            run_blocking(move || runtime.settle_runs()).await?;
            let write = self.enter_write().await;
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
            let (runtime, key) = (Arc::clone(self), key.clone());
            let cut = run_blocking(move || runtime.cut_synced(write, &key, for_refs)).await?;
            if cut.is_some() {
                return Ok(cut);
            }
        }
        Ok(None)
    }

    /// Set the state aside under the gate `write`, let the writers go on, then write and list
    /// the files of that state. `None` while a background seal is running.
    fn cut_synced<Gate>(
        &self,
        write: Gate,
        key: &[u8; 32],
        for_refs: bool,
    ) -> StorageResult<Option<DatabaseSnapshot>> {
        let physical = &self.physical;
        cas_delete::require_clear(physical)?;
        let marker = open_marker(physical)?;
        // The catalog names each reference before the commit that uses it.
        let references = if for_refs {
            None
        } else {
            Some(local_file_ref::pinned_catalog(self)?)
        };
        let Some(main) = physical.home.pin().map_err(map)? else {
            return Ok(None);
        };
        let Some(files) = physical.cas.pin().map_err(map)? else {
            return Ok(None);
        };
        drop(write);
        self.resume_writes();
        let main = main.finish().map_err(map)?;
        let files = files.finish().map_err(map)?;
        // Commits acknowledge after an ordered write. The files of a snapshot leave this
        // machine, so the drive is flushed to the medium first.
        laststore::flush_drive(physical.path()).map_err(map)?;
        let mut cut = DatabaseSnapshot {
            native_frontier: main.root().frontier() + files.root().frontier(),
            heads: stream_heads_at(&physical.home, main.root())?,
            marker,
            record_view: (Arc::clone(&physical.home), main.root().clone()),
            main,
            files,
            // Synced snapshots may already have cloud-only attachments.
            initial_cas: None,
            originals: std::collections::BTreeMap::new(),
            omitted: std::sync::OnceLock::new(),
            files_root: physical.cas.path().to_path_buf(),
            _files_stage: None,
        };
        if let Some(references) = references {
            let frontier = cut.main.root().frontier();
            let staged = files::capture(physical, &cut.files, key, &references, frontier)?;
            if let Some((files, stage)) = staged {
                cut.files = files;
                cut.files_root = stage.path().to_path_buf();
                cut._files_stage = Some(stage);
            }
        }
        Ok(Some(cut))
    }
}

/// The head row of every device stream in the pinned records.
fn stream_heads_at(
    home: &RunHome,
    root: &RunRoot,
) -> StorageResult<Vec<(String, ReplayStreamHead)>> {
    let mut heads = Vec::new();
    live_file_refs::scan_prefix(
        native_routing::collection_for_namespace(METADATA_NAMESPACE),
        HEAD_PREFIX,
        |budget| Ok(home.read_root(root, budget)),
        |key, value| {
            if heads.len() == MAX_STREAMS {
                return Err("the store holds more device streams than a snapshot can name".into());
            }
            heads.push(head_row(&key, value).map_err(|error| error.to_string())?);
            Ok(false)
        },
    )
    .map_err(StorageError::invalid)?;
    Ok(heads)
}
