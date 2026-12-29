//! Native disk backend with complete-request admission, CAS deletion recovery, and captured read roots.

use super::error::{StorageError, StorageResult};
use crate::resident::CoreWarmSet;
use crate::storage::{disk_cleanup::CleanupJob, format::CREATION_INTENT};
use lastdb_model::storage_policy::native_read::EAGER_WORK_BYTES;
use laststore::disk_run::home::{HomeMutation, ReadBudget};
use laststore::space::{SpacePolicy, SpaceReservation};
use serde::Serialize;
use std::fs::{self, File};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::{io::ErrorKind, time::Duration, time::Instant};
use tokio::runtime::{Handle, RuntimeFlavor};

mod kv;
pub(in crate::storage) use kv::native_routing;
pub(in crate::storage) mod physical;
pub(in crate::storage) mod read;
mod read_frontiers;
pub(crate) mod record_warm;
mod run_commit;
pub(in crate::storage) mod run_node;
mod run_open;
pub(in crate::storage) use run_node as admit;
mod store_marker;
pub use store_marker::require_repaired_file_reader;
pub use store_marker::{
    require_chunked_file_reader, require_deferred_file_reader, require_missing_file_reader,
};
pub(crate) mod transaction;
mod user_data;
mod write_pause;
pub use user_data::path_holds_user_data;
pub use write_pause::WritePause;

pub use super::disk_backup::{snapshot, NativeCloudWorkGuard};
pub use crate::storage::disk_cleanup::{
    NativeCleanupBoundary, NativeCleanupHome, NativeCleanupPhase, NativeCleanupStatus,
};
pub use crate::storage::format::{
    ACCEPTED_HOME_FORMAT_BYTES, HOME_FORMAT, HOME_FORMAT_BYTES, HOME_FORMAT_FILE, HOME_MIN_READER,
    LAYOUT_FILE, RETIRED_NODE_MARKER,
};
pub use cas_delete::{CasDeleteRecovery, CasDeleteRecoveryOutcome};
pub use laststore::disk_run::home::{LogicalInventory, RunHomeDiagnostics};
pub(crate) use physical::CAS_COLLECTION;
pub use {
    physical::NativeDiskStatus, run_commit::NativeFlushReceipt, run_node::store_is_released,
    run_node::CAS_DIR, run_node::RUN_DIR, transaction::PackReadScope,
};

#[derive(Serialize)]
pub struct NativeStorageDiagnostics {
    pub main: RunHomeDiagnostics,
    pub cas: RunHomeDiagnostics,
}

#[derive(Clone, Copy, Debug)]
pub struct NativeMemoryPurgeReport {
    pub records_purged: u64,
    pub target_met: bool,
}

#[derive(Clone)]
pub(in crate::storage) struct NativeReadView {
    pub(in crate::storage) root: physical::V2Root,
    pub(in crate::storage::disk_pack) revision: u64,
}

pub(in crate::storage) async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> StorageResult<T> + Send + 'static,
) -> StorageResult<T> {
    if Handle::try_current().is_ok_and(|h| matches!(h.runtime_flavor(), RuntimeFlavor::MultiThread))
    {
        tokio::task::block_in_place(work)
    } else {
        tokio::task::spawn_blocking(work).await?
    }
}

pub struct PackRuntime {
    pub(in crate::storage) instance_id: u64,
    pub(in crate::storage) physical: physical::V2Home,
    pub(in crate::storage) cleanup_job: Arc<CleanupJob>,
    pub(in crate::storage) accepted: Option<crate::storage::disk_backup::accepted::Log>,
    /// The author that signs the captured writes of this store.
    pub(in crate::storage) capture_author:
        std::sync::OnceLock<Arc<dyn crate::storage::disk_backup::accepted::CaptureAuthor>>,
    pub(in crate::storage) local_file_refs: crate::storage::local_file_ref::LocalFileRefsState,
    pub(in crate::storage) active_read_frontiers: Arc<read_frontiers::ActiveReadFrontiers>,
    pub(in crate::storage) view: Arc<RwLock<NativeReadView>>,
    pub(in crate::storage::disk_pack) prepare_gate: Arc<tokio::sync::Mutex<()>>,
    pub(in crate::storage::disk_pack) write_gate: Arc<tokio::sync::Mutex<()>>,
    pub(in crate::storage) queue: Mutex<run_commit::WriteQueue>,
    pub(in crate::storage::disk_pack) completed: tokio::sync::watch::Sender<u64>,
    /// Until when new local writes wait. See [`WritePause`].
    pub(in crate::storage::disk_pack) paused_until:
        tokio::sync::watch::Sender<Option<tokio::time::Instant>>,
    pub(in crate::storage) core: Arc<Mutex<CoreWarmSet>>,
    pub(in crate::storage) failed: AtomicBool,
    pub(in crate::storage::disk_pack) initializing: AtomicBool,
    pub(in crate::storage) serving: AtomicBool,
    pub(in crate::storage::disk_pack) failed_write: Mutex<Option<SpaceReservation>>,
    pub(in crate::storage) space_policy: SpacePolicy,
    pub(in crate::storage) file_chunks_write: bool,
    pub(in crate::storage) commit_timing: Option<std::sync::Arc<dyn crate::storage::CommitTiming>>,
}

/// Inputs for opening one native store. The node shell fills the process flags.
#[derive(Clone, Default)]
pub(crate) struct StoreOpen {
    pub capture_accepted: bool,
    pub file_chunks_write: bool,
    pub commit_timing: Option<std::sync::Arc<dyn crate::storage::CommitTiming>>,
}

impl PackRuntime {
    pub fn requires_recovery(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(in crate::storage) fn commit_timing(&self) -> Option<&dyn crate::storage::CommitTiming> {
        self.commit_timing.as_deref()
    }

    /// Attach size ceiling for this store's injected file-chunk write flag.
    #[must_use]
    pub fn attach_limit(&self) -> u64 {
        crate::storage::file_chunks::attach_limit(self.file_chunks_write)
    }

    pub(in crate::storage) fn min_active_main_frontier(&self, fallback: u64) -> u64 {
        self.active_read_frontiers.min_active_or(fallback)
    }

    pub fn published_frontier(&self) -> u64 {
        self.view.try_read().map_or_else(
            |_| self.physical.current_root().frontier(),
            |view| view.root.frontier(),
        )
    }

    pub(crate) fn batch_operation_limit(&self) -> usize {
        16_384
    }

    pub(crate) fn fresh_initialization_pending(&self) -> bool {
        self.initializing.load(Ordering::Acquire)
    }

    pub async fn diagnostics_native(
        &self,
        inventory: bool,
    ) -> StorageResult<Option<NativeStorageDiagnostics>> {
        let timing = std::env::var("LASTDB_SNAPSHOT_TIMING");
        if !timing.is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on")) {
            return Ok(None);
        }
        if inventory && !self.queue.lock().expect("native queue").requests.is_empty() {
            let msg = "inventory requires a checkpoint without accepted writes";
            return Err(StorageError::invalid(msg));
        }
        let (main, cas) = (
            Arc::clone(&self.physical.home),
            Arc::clone(&self.physical.cas),
        );
        tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(60);
            Ok(Some(NativeStorageDiagnostics {
                main: main.diagnostics(inventory, deadline).map_err(map)?,
                cas: cas.diagnostics(inventory, deadline).map_err(map)?,
            }))
        })
        .await?
    }

    pub fn purge_clean_memory(&self, target_bytes: u64) -> StorageResult<NativeMemoryPurgeReport> {
        let err = || StorageError::backend("native warm set lock is unavailable");
        let _view = self.view.read().map_err(|_| err())?;
        let mut core = self.core.lock().map_err(|_| err())?;
        let target = usize::try_from(target_bytes).unwrap_or(usize::MAX);
        let (purged, _, after) = core.purge_clean_to_bytes(target);
        Ok(NativeMemoryPurgeReport {
            records_purged: purged as u64,
            target_met: after as u64 <= target_bytes,
        })
    }

    pub(crate) async fn finish_fresh_initialization(self: &Arc<Self>) -> StorageResult<()> {
        if !self.fresh_initialization_pending() {
            return Ok(());
        }
        if transaction::PendingBatch::current(self).is_some() {
            let msg = "current creation needs its own durable transaction";
            return Err(creation_refusal(msg));
        }
        let (gate, runtime) = (self.enter_write().await, Arc::clone(self));
        run_blocking(move || {
            let _gate = gate;
            if runtime.requires_recovery() {
                let msg = "current creation requires a snapshot reopen";
                return Err(creation_refusal(msg));
            }
            if runtime.fresh_initialization_pending() {
                runtime.mark_accepted_born(runtime.physical.current_root().frontiers())?;
                let path = runtime.physical.path();
                let node = path
                    .parent()
                    .ok_or_else(|| StorageError::invalid("no node home"))?;
                let removed = fs::remove_file(node.join(CREATION_INTENT));
                removed.or_else(|e| (e.kind() == ErrorKind::NotFound).then_some(()).ok_or(e))?;
                File::open(node)?.sync_all()?;
                runtime.initializing.store(false, Ordering::Release);
            }
            Ok(())
        })
        .await
    }

    pub(in crate::storage::disk_pack) async fn mutate(
        self: &Arc<Self>,
        ops: Vec<HomeMutation>,
    ) -> StorageResult<()> {
        if let Some(pending) = transaction::PendingBatch::current(self) {
            return pending.stage(ops);
        }
        let (gate, runtime) = (self.enter_write().await, Arc::clone(self));
        run_blocking(move || {
            let _gate = gate;
            runtime.commit(ops)
        })
        .await
    }
}

pub(in crate::storage) fn creation_refusal(message: &str) -> StorageError {
    StorageError::invalid(format!("native home creation refused: {message}"))
}

#[derive(Clone)]
pub(crate) struct PackNamespacedStore {
    pub(in crate::storage) runtime: Arc<PackRuntime>,
}

#[derive(Clone)]
pub(crate) struct PackKvStore {
    runtime: Arc<PackRuntime>,
    namespace: String,
}

pub(in crate::storage) fn map(error: laststore::Error) -> StorageError {
    StorageError::from_laststore(error)
}

pub(in crate::storage) fn budget() -> ReadBudget {
    ReadBudget::new(EAGER_WORK_BYTES, 10_000)
}

pub(in crate::storage) mod cas_delete;
