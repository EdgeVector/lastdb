//! Open or create one native node store from injected shell options.

use super::run_node::{
    admit_stopped_home, cas_key, clean_stopped_creation, creation_stopped, home_key,
    initialize_home, local_refs_key, require_key, CAS_DIR, RUN_DIR,
};
use super::store_marker::require_home_format;
use super::{
    cas_delete, map, physical, NativeReadView, PackNamespacedStore, PackRuntime, StorageError,
    StorageResult, StoreOpen,
};
use crate::storage::disk_backup::accepted::Log;
use crate::storage::disk_cleanup::CleanupJob;
use crate::storage::format::{
    CREATION_INTENT, HOME_FORMAT_BYTES, HOME_FORMAT_FILE, LAYOUT_BYTES, LAYOUT_FILE,
    STAGED_HOME_FORMAT_FILE, STAGED_LAYOUT_FILE,
};
use crate::storage::local_file_ref;
use laststore::disk_run::home::RunHome;
use laststore::space::SpacePolicy;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};

impl PackNamespacedStore {
    pub(crate) fn open_keyed(
        path: &Path,
        key: Option<&[u8; 32]>,
        open: &StoreOpen,
    ) -> StorageResult<Self> {
        let is_new = match fs::read_dir(path) {
            Ok(mut dir) => dir.next().is_none(),
            Err(e) if e.kind() == ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        };
        if is_new || creation_stopped(path)? {
            return Self::create_run(path, require_key(key)?, open);
        }
        Self::open_run(path, key, open)
    }

    fn create_run(path: &Path, node_key: &[u8; 32], open: &StoreOpen) -> StorageResult<Self> {
        fs::create_dir_all(path)?;
        let folder = File::open(path)?;
        os_compat::try_lock(&folder).map_err(|e| {
            StorageError::invalid(format!(
                "another owner is creating this home or lock failed: {e}"
            ))
        })?;
        if !path.join(LAYOUT_FILE).try_exists()? {
            if creation_stopped(path)? {
                clean_stopped_creation(path)?;
            } else if fs::read_dir(path)?.next().is_some() {
                return Err(StorageError::invalid(
                    "format v2 creation requires an empty node home",
                ));
            }
            drop(File::create(path.join(CREATION_INTENT))?);
            folder.sync_all()?;
            let main = RunHome::create(&path.join(RUN_DIR), &home_key(node_key)).map_err(map)?;
            drop(RunHome::create(&path.join(CAS_DIR), &cas_key(node_key)).map_err(map)?);
            initialize_home(&main, node_key)?;
            drop(main);
            // The home format first: a store whose layout marker exists is complete.
            for (staged, bytes, name) in [
                (STAGED_HOME_FORMAT_FILE, HOME_FORMAT_BYTES, HOME_FORMAT_FILE),
                (STAGED_LAYOUT_FILE, LAYOUT_BYTES, LAYOUT_FILE),
            ] {
                let staged = path.join(staged);
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&staged)?;
                file.write_all(bytes)?;
                file.sync_all()?;
                fs::rename(&staged, path.join(name))?;
            }
            folder.sync_all()?;
        }
        let store = Self::open_run(path, Some(node_key), open);
        drop(folder);
        store
    }

    fn open_run(path: &Path, node_key: Option<&[u8; 32]>, open: &StoreOpen) -> StorageResult<Self> {
        let node_key = require_key(node_key)?;
        require_home_format(path)?;
        admit_stopped_home(path, node_key)?;
        let mut space_policy = SpacePolicy::default();
        if let Some(raw) = std::env::var_os("LASTDB_DISK_CAP_BYTES") {
            let parsed = raw
                .to_str()
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&n| n > 0);
            space_policy.disk_cap_bytes = parsed
                .ok_or_else(|| StorageError::invalid("LASTDB_DISK_CAP_BYTES must be positive"))?;
        }
        // Record commits go through the commit log: one frame and one ordered flush each.
        let timing = open.commit_timing.clone();
        let home =
            RunHome::open_logged_timed(&path.join(RUN_DIR), &home_key(node_key), timing.clone());
        let home = Arc::new(home.map_err(map)?);
        let cas = Arc::new(
            RunHome::open_timed(&path.join(CAS_DIR), &cas_key(node_key), timing.clone())
                .map_err(map)?,
        );
        let mut physical = physical::V2Home::new(home, cas);
        physical.cas_delete_recovery = cas_delete::recover(&physical)?;
        let current = physical.current_root();
        let cleanup_job = Arc::new(CleanupJob::open(&physical));
        let initializing_now = path.join(CREATION_INTENT).try_exists()?;
        let accepted = if open.capture_accepted {
            Some(Log::open(
                &physical,
                current.frontiers(),
                || super::user_data::has_user_data(&physical, &current),
                initializing_now,
            )?)
        } else {
            None
        };
        let initializing = AtomicBool::new(initializing_now);
        let main_frontier = current.main.frontier();
        let view = NativeReadView {
            root: current,
            revision: 0,
        };
        static NEXT_INSTANCE_ID: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(1);
        let runtime = Arc::new(PackRuntime {
            instance_id: NEXT_INSTANCE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            physical,
            cleanup_job,
            accepted,
            capture_author: std::sync::OnceLock::new(),
            local_file_refs: local_file_ref::LocalFileRefsState::new(local_refs_key(node_key)),
            active_read_frontiers: Arc::default(),
            view: Arc::new(RwLock::new(view)),
            prepare_gate: Arc::default(),
            write_gate: Arc::default(),
            queue: Mutex::default(),
            completed: tokio::sync::watch::channel(0).0,
            paused_until: tokio::sync::watch::channel(None).0,
            core: Arc::default(),
            failed: AtomicBool::new(false),
            serving: AtomicBool::new(false),
            initializing,
            failed_write: Mutex::new(None),
            space_policy,
            file_chunks_write: open.file_chunks_write,
            commit_timing: timing,
        });
        crate::storage::local_file_ref::reconcile_on_open(&runtime, main_frontier)?;
        runtime.spawn_merges();
        Ok(Self { runtime })
    }
}
