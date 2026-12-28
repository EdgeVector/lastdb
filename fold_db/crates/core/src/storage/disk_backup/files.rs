//! Seal local references into the snapshot's private CAS publication.

use crate::storage::disk_pack::{admit, map, physical::V2Home, run_node};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::CAS_COLLECTION;
use crate::storage::local_file_ref;
use laststore::disk_run::home::{HomeMutation, RunHome, RunSnapshot, LOCK, RUNS};
use laststore::space::{reserve_space, SpacePolicy, SpaceReservation};
use os_compat::unix::fs::{FileExt, MetadataExt};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

#[path = "stage_lease.rs"]
mod lease;

pub(super) const BATCH_BYTES: usize = 16 << 20;
pub(super) const BATCH_ROWS: usize = 1024;

pub(super) struct Stage {
    path: PathBuf,
    _lease: File,
    _space: SpaceReservation,
}

impl Stage {
    fn create(parent: &Path, bytes: u64) -> StorageResult<Self> {
        lease::reclaim(parent);
        let space = reserve_space(parent, &SpacePolicy::default(), bytes).map_err(map)?;
        let (path, guard) = lease::create(parent)?;
        Ok(Self {
            path,
            _lease: guard,
            _space: space,
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.path) {
            tracing::warn!(%error, "could not remove the owned snapshot file staging directory");
        }
    }
}

/// `references` and `main_frontier` belong to the same cut as `source`.
pub(super) fn capture(
    physical: &V2Home,
    source: &RunSnapshot,
    content_key: &[u8; 32],
    references: &local_file_ref::PinnedCatalog,
    main_frontier: u64,
) -> StorageResult<Option<(RunSnapshot, Stage)>> {
    let data = physical
        .path()
        .parent()
        .ok_or_else(|| StorageError::invalid("snapshot data root"))?;
    let Some(bytes) = local_file_ref::snapshot_budget(references, main_frontier)? else {
        lease::reclaim(data);
        return Ok(None);
    };
    let stage = Stage::create(data, bytes)?;
    copy_publication(physical.cas.path(), source, stage.path())?;
    let home = RunHome::open_timed(
        stage.path(),
        &run_node::cas_key(content_key),
        physical.cas.commit_timing(),
    )
    .map_err(map)?;
    let mut pending = Vec::new();
    let mut bytes = 0;
    local_file_ref::snapshot_rows(references, content_key, main_frontier, |path, row| {
        if pending.len() >= BATCH_ROWS || (!pending.is_empty() && bytes + row.len() > BATCH_BYTES) {
            home.commit(std::mem::take(&mut pending)).map_err(map)?;
            bound_inputs(&home)?;
            bytes = 0;
        }
        bytes += row.len();
        pending.push(HomeMutation::new(CAS_COLLECTION, path, Some(row)));
        Ok(())
    })?;
    if !pending.is_empty() {
        home.commit(pending).map_err(map)?;
    }
    Ok(Some((home.snapshot().map_err(map)?, stage)))
}

/// Open exactly the pinned CURRENT, even if the live store has since compacted.
/// Only the descriptor and CURRENT are copied. The immutable runs are linked
/// from the live, preserved first-snapshot, or local-file publication.
pub(super) fn open_pinned(
    root: &Path,
    source: &RunSnapshot,
    key: &[u8; 32],
) -> StorageResult<(RunHome, Stage)> {
    let parent = root
        .parent()
        .ok_or_else(|| StorageError::invalid("snapshot file root"))?;
    let bytes = source
        .files()
        .map_err(map)?
        .into_iter()
        .filter(|(path, _)| !path.starts_with(RUNS))
        .try_fold(0u64, |size, (_, n)| size.checked_add(n))
        .ok_or_else(|| StorageError::invalid("snapshot file metadata overflow"))?;
    let stage = Stage::create(parent, bytes)?;
    copy_publication(root, source, stage.path())?;
    let home = RunHome::open(stage.path(), &run_node::cas_key(key)).map_err(map)?;
    bound_inputs(&home)?;
    Ok((home, stage))
}

/// Each tiered run can hold a full attachment at the merge cursor. Use the
/// native merger on private staging homes before one reader has to open a
/// separate cursor for every batch of a large collection of linked files.
pub(super) fn bound_inputs(home: &RunHome) -> StorageResult<()> {
    let policy = SpacePolicy::default();
    loop {
        let (tiered, merging, _) = home.run_totals();
        if tiered + merging < 8
            || !home.needs_merge()
            || !home.merge_step_with_space(&policy).map_err(map)?
        {
            return Ok(());
        }
    }
}

fn copy_publication(root: &Path, source: &RunSnapshot, target: &Path) -> StorageResult<()> {
    admit::create_private_dir(&target.join(RUNS))?;
    admit::open_private_write(&target.join(LOCK), true)?.sync_all()?;
    for (relative, length) in source.files().map_err(map)? {
        let input = source.open_file(&relative).map_err(map)?;
        let before = input.metadata()?;
        if !before.is_file() || before.len() != length {
            return Err(StorageError::invalid("snapshot file publication changed"));
        }
        let destination = target.join(&relative);
        if relative.starts_with(RUNS) {
            fs::hard_link(root.join(&relative), &destination)?;
            let copied = fs::symlink_metadata(&destination)?;
            if !copied.is_file() || (before.dev(), before.ino()) != (copied.dev(), copied.ino()) {
                return Err(StorageError::invalid("snapshot file hard link changed"));
            }
        } else {
            let mut output = admit::open_private_write(&destination, true)?;
            // RunSnapshot clones the descriptor and CURRENT handles. Read by
            // offset so parallel visits never move one another's file cursors.
            let mut buffer = [0u8; 8192];
            let mut offset = 0;
            while offset < length {
                let n = (length - offset).min(buffer.len() as u64) as usize;
                input.read_exact_at(&mut buffer[..n], offset)?;
                output.write_all(&buffer[..n])?;
                offset += n as u64;
            }
            if input.metadata()?.len() != length {
                return Err(StorageError::invalid("snapshot file publication changed"));
            }
            output.sync_all()?;
        }
    }
    File::open(target.join(RUNS))?.sync_all()?;
    File::open(target)?.sync_all()?;
    Ok(())
}
