//! The local alternate-key sidecar: one laststore run home in `data/local/alt-keys/`.
//!
//! `data/local/` holds device-only data derived from the store. A snapshot
//! names a fixed list of files and never this folder, a restore starts without
//! it, and LastDB builds it again, so it is safe to delete. The sidecar opens
//! with a commit log and its own key, derived from the store key with the
//! label `lastdb:alt-keys:v1`.

use super::{map, run_blocking, run_node, PackRuntime};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::{ALT_KEYS_DIR, LOCAL_DIR};
use laststore::disk_run::home::{HomeMutation, ReadBudget, RunHome};
use laststore::space::SpacePolicy;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const COLLECTION: &str = "alt_keys";
/// Most merge steps after one commit. Later commits finish the work.
const MERGE_STEPS: usize = 4;
/// Most keys in one batch read of the run home.
const GET_BATCH: usize = 8192;

/// One open sidecar home. One follower task writes it; reads hold one root.
pub(crate) struct SidecarHome {
    home: RunHome,
    /// Set when a read or a commit of this home failed, or a row did not
    /// decode. The follower then builds every key again.
    damaged: AtomicBool,
    /// The store's space policy, `LASTDB_DISK_CAP_BYTES` included.
    space: SpacePolicy,
}

impl SidecarHome {
    /// Open the sidecar of the store `runtime` serves, creating it when absent.
    /// A sidecar that does not open is deleted and created again, except one
    /// that another owner holds.
    pub(crate) fn open(runtime: &PackRuntime, node_key: &[u8; 32]) -> StorageResult<Self> {
        let data = runtime
            .physical
            .path()
            .parent()
            .ok_or_else(|| StorageError::invalid("the store has no data folder"))?;
        let local = data.join(LOCAL_DIR);
        match run_node::private_dir_status(&local)? {
            Some(true) => {}
            Some(false) => {
                return Err(StorageError::invalid(
                    "data/local is not a private folder of this user",
                ))
            }
            None => run_node::create_private_dir(&local)?,
        }
        let root = local.join(ALT_KEYS_DIR);
        let key = run_node::alt_keys_key(node_key);
        match open_or_create(&root, &key) {
            Ok(home) => Ok(Self::new(home, runtime)),
            Err(error @ laststore::Error::HomeBusy(_)) => Err(map(error)),
            Err(error) => {
                tracing::warn!(%error, path = %root.display(),
                    "the alternate-key sidecar does not open; LastDB deletes it and builds it again");
                if let Err(e) = std::fs::remove_dir_all(&root) {
                    if e.kind() != ErrorKind::NotFound {
                        return Err(e.into());
                    }
                }
                open_or_create(&root, &key)
                    .map(|home| Self::new(home, runtime))
                    .map_err(map)
            }
        }
    }

    fn new(home: RunHome, runtime: &PackRuntime) -> Self {
        Self {
            home,
            damaged: AtomicBool::new(false),
            space: runtime.space_policy.clone(),
        }
    }

    /// Record that this home or one of its rows is damaged.
    pub(crate) fn mark_damaged(&self) {
        self.damaged.store(true, Ordering::Release);
    }

    /// True once after a read, a commit, or a row of this home failed.
    pub(crate) fn take_damaged(&self) -> bool {
        self.damaged.swap(false, Ordering::AcqRel)
    }

    fn track<T>(&self, result: StorageResult<T>) -> StorageResult<T> {
        if result.is_err() {
            self.mark_damaged();
        }
        result
    }

    /// The values at `keys`, in order.
    pub(crate) async fn get_many(
        self: &Arc<Self>,
        keys: Vec<String>,
    ) -> StorageResult<Vec<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let me = Arc::clone(self);
        let read = run_blocking(move || {
            let mut out = Vec::with_capacity(keys.len());
            let root = me.home.current_root();
            for chunk in keys.chunks(GET_BATCH) {
                let coords: Vec<(String, String)> = chunk
                    .iter()
                    .map(|key| (COLLECTION.to_owned(), key.clone()))
                    .collect();
                let mut read = me.home.read_root(&root, budget());
                for row in read.get_many_bounded(&coords, u64::MAX).map_err(map)? {
                    out.push(row.map_err(map)?);
                }
            }
            Ok(out)
        })
        .await;
        self.track(read)
    }

    /// Up to `limit` rows with `start <= key < end`, in key order.
    pub(crate) async fn range(
        self: &Arc<Self>,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: usize,
    ) -> StorageResult<Vec<(String, Vec<u8>)>> {
        if limit == 0 || start >= end {
            return Ok(Vec::new());
        }
        let me = Arc::clone(self);
        let read = run_blocking(move || {
            let mut read = me.home.read_root(&me.home.current_root(), budget());
            let mut rows = read
                .administrative_range(COLLECTION, &start, &end)
                .map_err(map)?;
            Ok(rows.next_page(limit).map_err(map)?.records)
        })
        .await;
        self.track(read)
    }

    /// Write every put (`Some`) and delete (`None`) in one commit, then do a
    /// few merge steps.
    pub(crate) async fn commit(
        self: &Arc<Self>,
        ops: Vec<(String, Option<Vec<u8>>)>,
    ) -> StorageResult<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let me = Arc::clone(self);
        let written = run_blocking(move || {
            let ops = ops
                .into_iter()
                .map(|(key, body)| HomeMutation::new(COLLECTION, key, body))
                .collect();
            me.home.commit(ops).map_err(map)?;
            Ok(me)
        })
        .await;
        let me = self.track(written)?;
        // A merge step that fails, for example on the space policy, leaves the
        // commit in place; a later commit tries again.
        let merged = run_blocking(move || {
            for _ in 0..MERGE_STEPS {
                if !me.home.needs_merge()
                    || !me.home.merge_step_with_space(&me.space).map_err(map)?
                {
                    break;
                }
            }
            Ok(())
        })
        .await;
        if let Err(error) = merged {
            tracing::warn!(%error, "an alternate-key sidecar merge step failed");
        }
        Ok(())
    }

    /// Seal the logged commits into a run at a clean stop.
    pub(crate) fn close(&self) -> StorageResult<()> {
        self.home.close_log().map_err(map)
    }
}

fn open_or_create(root: &Path, key: &[u8; 32]) -> laststore::Result<RunHome> {
    if !root.try_exists()? {
        drop(RunHome::create(root, key)?);
    }
    RunHome::open_logged(root, key)
}

fn budget() -> ReadBudget {
    ReadBudget::new(64 << 20, 1_000_000)
}
