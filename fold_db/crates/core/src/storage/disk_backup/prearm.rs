//! Preserve the two native roots of a home that held data before it started signed capture.

use super::accepted::{self, Log};
use super::snapshot::DatabaseSnapshot;
use crate::storage::disk_pack::{
    admit, cas_delete, map, physical::V2Home, run_node, PackRuntime, CAS_DIR, RUN_DIR,
};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::local_file_ref;
use laststore::disk_run::home::{RunHome, LOCK, RUNS};
use os_compat::unix::fs::MetadataExt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const READY: &str = disk_format::layout::PREARM_READY_FILE;
const STAGING: &str = disk_format::layout::PREARM_STAGING_FILE;
const SOURCE_FRONTIER: &str = disk_format::layout::PREARM_SOURCE_HEAD_FILE;
// Match the snapshot manifest's file count bound and the LastDB Cloud relay's 5 GB single-blob ceiling.
const MAX_FILES: usize = 4096;
const MAX_FILE_BYTES: u64 = 5_000_000_000;

pub(in crate::storage::disk_backup) fn has_ready(physical: &V2Home) -> bool {
    checkpoint_path(physical, READY)
        .and_then(|ready| private_directory(&ready))
        .unwrap_or(false)
}

/// Keep the files of the home exactly as they are now, as the cut of its first snapshot, and
/// record that cut in the spool.
///
/// The caller holds the write gate and the spool holds no entry yet, so every write after this
/// call enters the spool and none is in the cut twice. The cut is made of hard links to the
/// immutable run files and copies of the few small files, so it is quick and survives a restart.
/// A cut left by an earlier start that still matches the files is kept.
pub(super) fn stage_and_pin(runtime: &PackRuntime, log: &Log, key: &[u8; 32]) -> StorageResult<()> {
    let physical = &runtime.physical;
    let ready = checkpoint_path(physical, READY)?;
    let frontier = physical.current_root().frontier();
    if let Some(saved) = open(physical, key)? {
        if saved.native_frontier == frontier {
            File::open(ready.parent().ok_or_else(unavailable)?)?.sync_all()?;
            return pin_frontier(runtime, log, frontier);
        }
        // No entry exists yet, so the files may be cut again.
        release(physical)?;
    }
    runtime.settle_runs()?;
    stage_fresh(runtime, log, key)
}

/// Replace the preserved first-snapshot cut with the freshly settled live store and clear
/// any unsent local spool entries now baked into that cut.
///
/// The caller holds the write gate and has confirmed the relay holds no streams or snapshot
/// covering streams yet. Releasing the previous cut before clearing the spool ensures an
/// interrupted clear is finished on the next boot by [`PackRuntime::begin_first_snapshot`].
pub(super) fn recut_and_pin(runtime: &PackRuntime, log: &Log, key: &[u8; 32]) -> StorageResult<()> {
    if !log.is_unstarted_initial() {
        return Err(StorageError::invalid(
            "initial snapshot can only be re-cut before any entry is uploaded",
        ));
    }
    cas_delete::require_clear(&runtime.physical)?;
    release(&runtime.physical)?;
    let chain = runtime
        .capture_author()
        .map(|author| crate::storage::format::metadata::chain_key(author.device()));
    if let Some(change) = log
        .clear_for_initial_snapshot(&runtime.physical, chain.as_deref())
        .map_err(accepted::storage)?
    {
        log.apply(change, |ops| runtime.commit(ops))?;
    }
    runtime.settle_runs()?;
    stage_fresh(runtime, log, key)
}

fn stage_fresh(runtime: &PackRuntime, log: &Log, key: &[u8; 32]) -> StorageResult<()> {
    let physical = &runtime.physical;
    let data_root = data(physical)?;
    let ready = checkpoint_path(physical, READY)?;
    cas_delete::require_clear(physical)?;
    // Read the sidecar under the same gate as both roots. Original files
    // are verified individually at upload and never staged here.
    let (cut, catalog) = {
        let _references = local_file_ref::catalog_lock(runtime)?;
        let cut = DatabaseSnapshot::from_roots(physical, Vec::new())?;
        (cut, local_file_ref::initial_catalog(data_root, key)?)
    };
    let frontier = cut.native_frontier;
    stage(data_root, &ready, &cut, catalog.as_deref())?;
    pin_frontier(runtime, log, frontier)
}

fn pin_frontier(runtime: &PackRuntime, log: &Log, frontier: u64) -> StorageResult<()> {
    let change = log
        .pin_initial_frontier(frontier)
        .map_err(accepted::storage)?;
    log.apply(change, |ops| runtime.commit(ops))?;
    laststore::flush_drive(runtime.physical.path()).map_err(map)
}

pub(super) fn open(physical: &V2Home, key: &[u8; 32]) -> StorageResult<Option<DatabaseSnapshot>> {
    let ready = checkpoint_path(physical, READY)?;
    if !private_directory(&ready)? {
        return Ok(None);
    }
    for root in [RUN_DIR, CAS_DIR] {
        let root = ready.join(root);
        if !private_directory(&root)? || !private_directory(&root.join(RUNS))? {
            return Err(unavailable());
        }
    }
    admit::admit_stopped_home(&ready, key)?;
    let main = RunHome::open_timed(
        &ready.join(RUN_DIR),
        &run_node::home_key(key),
        physical.home.commit_timing(),
    )
    .map_err(map)?;
    let files = RunHome::open_timed(
        &ready.join(CAS_DIR),
        &run_node::cas_key(key),
        physical.cas.commit_timing(),
    )
    .map_err(map)?;
    if main.identity() != physical.home.identity() || files.identity() != physical.cas.identity() {
        return Err(unavailable());
    }
    let pinned = V2Home::new(std::sync::Arc::new(main), std::sync::Arc::new(files));
    let mut cut = DatabaseSnapshot::from_roots(&pinned, Vec::new())?;
    cut.originals =
        local_file_ref::initial_originals(&ready, key, pinned.home.current_root().frontier())?;
    match fs::read_to_string(ready.join(SOURCE_FRONTIER)) {
        Ok(value) => cut.native_frontier = value.trim().parse().map_err(|_| unavailable())?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(Some(cut))
}

pub(super) fn release(physical: &V2Home) -> StorageResult<()> {
    let parent = checkpoint_parent(physical)?;
    let mut changed = false;
    for entry in [READY, STAGING] {
        let candidate = parent.join(entry);
        if private_directory(&candidate)? {
            fs::remove_dir_all(candidate)?;
            changed = true;
        }
    }
    if changed {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

fn stage(
    data: &Path,
    ready: &Path,
    cut: &DatabaseSnapshot,
    catalog: Option<&[u8]>,
) -> StorageResult<()> {
    let files = cut.files()?;
    if files.len() > MAX_FILES || files.iter().any(|(_, size)| *size > MAX_FILE_BYTES) {
        return Err(StorageError::invalid(
            "the first snapshot exceeds the signed file inventory limits",
        ));
    }
    let parent = ready.parent().ok_or_else(unavailable)?;
    let staging_bytes = files
        .iter()
        .filter(|(path, _)| !is_run_file(path))
        .map(|(_, size)| size)
        .sum::<u64>()
        .checked_add(catalog.map_or(0, |raw| raw.len() as u64))
        .ok_or_else(unavailable)?;
    let _space = laststore::space::reserve_space(
        data,
        &laststore::space::SpacePolicy::default(),
        staging_bytes,
    )
    .map_err(map)?;
    let staging = parent.join(STAGING);
    if private_directory(&staging)? {
        fs::remove_dir_all(&staging)?;
    }
    admit::create_private_dir(&staging)?;
    let result = stage_files(data, &staging, cut, files, catalog)
        .and_then(|()| fs::rename(&staging, ready).map_err(Into::into));
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn stage_files(
    data: &Path,
    staging: &Path,
    cut: &DatabaseSnapshot,
    files: Vec<(PathBuf, u64)>,
    catalog: Option<&[u8]>,
) -> StorageResult<()> {
    for root in [RUN_DIR, CAS_DIR] {
        let root = staging.join(root);
        admit::create_private_dir(&root)?;
        admit::create_private_dir(&root.join(RUNS))?;
        admit::open_private_write(&root.join(LOCK), true)?.sync_all()?;
    }
    for (relative, len) in files {
        let target = staging.join(&relative);
        let mut source = cut.open_file(&relative)?;
        let source_info = source.metadata()?;
        if !source_info.is_file() || source_info.len() != len {
            return Err(unavailable());
        }
        if is_run_file(&relative) {
            // The manifest pins these immutable runs while each hard link is made.
            fs::hard_link(cut.source_path(data, &relative), &target)?;
            let target_info = fs::symlink_metadata(&target)?;
            if !target_info.is_file()
                || source_info.dev() != target_info.dev()
                || source_info.ino() != target_info.ino()
            {
                return Err(unavailable());
            }
        } else {
            let mut destination = admit::open_private_write(&target, true)?;
            if io::copy(&mut source, &mut destination)? != len {
                return Err(unavailable());
            }
            destination.sync_all()?;
        }
    }
    // Local paths belong only to this private checkpoint. The cloud
    // inventory is built exclusively from DatabaseSnapshot::files().
    if let Some(raw) = catalog {
        let target = staging.join(disk_format::layout::LOCAL_FILE_REFS_FILE);
        let mut file = admit::open_private_write(&target, true)?;
        file.write_all(raw)?;
        file.sync_all()?;
    }
    let mut frontier = admit::open_private_write(&staging.join(SOURCE_FRONTIER), true)?;
    writeln!(frontier, "{}", cut.native_frontier)?;
    frontier.sync_all()?;
    for root in [RUN_DIR, CAS_DIR] {
        let root = staging.join(root);
        File::open(root.join(RUNS))?.sync_all()?;
        File::open(root)?.sync_all()?;
    }
    File::open(staging)?.sync_all()?;
    Ok(())
}

fn is_run_file(path: &Path) -> bool {
    [RUN_DIR, CAS_DIR].iter().any(|root| {
        path.strip_prefix(Path::new(*root).join(RUNS))
            .is_ok_and(|name| name.components().count() == 1)
    })
}

fn data(physical: &V2Home) -> StorageResult<&Path> {
    physical.path().parent().ok_or_else(unavailable)
}

fn checkpoint_path(physical: &V2Home, entry: &str) -> StorageResult<PathBuf> {
    Ok(checkpoint_parent(physical)?.join(entry))
}

fn checkpoint_parent(physical: &V2Home) -> StorageResult<&Path> {
    data(physical)?.parent().ok_or_else(unavailable)
}

fn private_directory(path: &Path) -> StorageResult<bool> {
    match admit::private_dir_status(path)? {
        Some(true) => Ok(true),
        Some(false) => Err(unavailable()),
        None => Ok(false),
    }
}

fn unavailable() -> StorageError {
    StorageError::invalid("the exact initial database checkpoint is unavailable")
}
