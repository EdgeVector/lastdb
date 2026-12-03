//! Per-home local file reference sidecar catalog and verified external file reads.

mod catalog;

use super::disk_pack::{admit, read::ReadContext, run_node, PackRuntime};
use super::error::{StorageError, StorageResult};
use catalog::{load_catalog, reconcile_entries, sweep_temp_files, write_catalog, Entry};
use lastdb_model::hex::{hex_lower, sha256_hex};
use lastdb_model::record_value::FileMarker;
use lastdb_model::storage_policy::native_write::LOCAL_FILE_INPUT_MEMORY_BYTES;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;
use zeroize::{Zeroize, Zeroizing};

/// Largest plaintext file a record may name. `describe` refuses a larger one at the write.
///
/// A sealed file row adds `1 + NONCE_SIZE + TAG_SIZE` (29 bytes) and must fit
/// inside a single `laststore::disk_run::MAX_RUN_VALUE_BYTES` (32 MiB) run value.
pub const MAX_RECORD_FILE_BYTES: u64 = (laststore::disk_run::MAX_RUN_VALUE_BYTES
    - (1 + crate::crypto::envelope::NONCE_SIZE + crate::crypto::envelope::TAG_SIZE))
    as u64;

pub(crate) type DescribedFile = (PathBuf, Option<String>, u64, String);

pub(crate) struct SidecarAddition {
    pub(crate) cas_key: String,
    pub(crate) path: PathBuf,
    pub(crate) sha256: String,
    pub(crate) size_bytes: u64,
}

pub(crate) enum SidecarOp {
    Add(SidecarAddition),
    Remove(String),
}

#[derive(Default)]
pub(crate) struct SidecarPlan {
    pub(crate) ops: Vec<SidecarOp>,
}

impl SidecarPlan {
    pub(crate) fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub(crate) fn has_additions(&self) -> bool {
        self.ops.iter().any(|op| matches!(op, SidecarOp::Add(_)))
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.ops.extend(other.ops);
    }
}

fn invalid(message: impl std::fmt::Display) -> StorageError {
    StorageError::InvalidOperation(message.to_string())
}

pub(super) fn catalog_lock(runtime: &PackRuntime) -> StorageResult<MutexGuard<'_, ()>> {
    runtime
        .local_file_refs_lock
        .lock()
        .map_err(|_| StorageError::backend("local file reference catalog lock"))
}

fn node_dir(runtime: &PackRuntime) -> StorageResult<PathBuf> {
    runtime
        .physical
        .path()
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| invalid("no node dir"))
}

/// The space a snapshot needs to seal every local file reference into a private
/// copy of the files store, or `None` when the home keeps no local reference.
pub(super) fn snapshot_budget(
    node: &Path,
    content_key: &[u8; 32],
    main_frontier: u64,
) -> StorageResult<Option<u64>> {
    let key = run_node::local_refs_key(content_key);
    let (catalog, _) = load_catalog(node, &key)?;
    let mut bytes = 1u64 << 20;
    let mut found = false;
    for entry in catalog
        .files
        .values()
        .filter(|e| e.is_live_at(main_frontier))
    {
        found = true;
        bytes = entry
            .size_bytes
            .checked_add(2048)
            .and_then(|size| size.checked_mul(2))
            .and_then(|size| bytes.checked_add(size))
            .ok_or_else(|| invalid("snapshot file size overflow"))?;
    }
    Ok(found.then_some(bytes))
}

/// Visit one verified, sealed reference at a time for a private snapshot CAS.
pub(super) fn snapshot_rows(
    node: &Path,
    content_key: &[u8; 32],
    main_frontier: u64,
    mut accept: impl FnMut(String, Vec<u8>) -> StorageResult<()>,
) -> StorageResult<()> {
    let key = run_node::local_refs_key(content_key);
    for (path, entry) in load_catalog(node, &key)?.0.files {
        if !entry.is_live_at(main_frontier) {
            continue;
        }
        if !path.starts_with(crate::storage::format::RECORD_FILE_PREFIX) {
            return Err(invalid("snapshot reference has an invalid file key"));
        }
        let bytes = Zeroizing::new(read_verified_local_file(&entry)?);
        let (sha256, row) = crate::storage::format::metadata::seal_row(content_key, &bytes)
            .map_err(|error| invalid(format!("snapshot file encryption: {error}")))?;
        if sha256 != entry.sha256 {
            return Err(invalid("snapshot file differs from its reference marker"));
        }
        accept(path, row)?;
    }
    Ok(())
}

pub(in crate::storage) fn sha256_regular_file(
    path: &Path,
    expected_size: Option<u64>,
) -> StorageResult<(u64, String)> {
    let display = path.display();
    let file = admit::open_nofollow_read(path)
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    let held = file
        .metadata()
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    if !held.is_file() {
        return Err(invalid(format!(
            "local file {display} is not a regular file"
        )));
    }
    if held.len() > MAX_RECORD_FILE_BYTES {
        return Err(invalid(format!(
            "local file {display} is {} bytes; a record file holds at most {MAX_RECORD_FILE_BYTES} bytes",
            held.len()
        )));
    }
    if expected_size.is_some_and(|size| held.len() != size) {
        return Err(invalid(format!("local file {display} size mismatch")));
    }
    let limit = expected_size.unwrap_or(held.len());
    let (mut reader, mut hasher, mut buffer, mut seen) = (
        file.take(limit.saturating_add(1)),
        Sha256::new(),
        [0u8; 65536],
        0u64,
    );
    while let count @ 1.. = reader.read(&mut buffer)? {
        seen = seen
            .checked_add(count as u64)
            .ok_or_else(|| invalid("length overflow"))?;
        hasher.update(&buffer[..count]);
    }
    (seen == held.len())
        .then(|| (seen, hex_lower(hasher.finalize())))
        .ok_or_else(|| invalid(format!("local file {display} changed during hash")))
}

fn forbidden_root(node: &Path) -> &Path {
    if let Some(dbs_dir) = node.parent().and_then(Path::parent) {
        if dbs_dir.file_name().and_then(|n| n.to_str()) == Some("databases") {
            if let Some(home) = dbs_dir.parent() {
                return home;
            }
        }
    }
    node
}

pub(crate) fn describe(runtime: &PackRuntime, path: &Path) -> StorageResult<DescribedFile> {
    let node = node_dir(runtime)?;
    let display = path.display();
    let canonical =
        fs::canonicalize(path).map_err(|e| invalid(format!("local file {display}: {e}")))?;
    canonical
        .to_str()
        .ok_or_else(|| invalid(format!("local file {display}: non-UTF-8 path")))?;
    let root = forbidden_root(&node);
    if canonical.starts_with(fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())) {
        return Err(invalid(
            "a local file reference must stay outside the node home",
        ));
    }
    // A snapshot and a receiving device hold the file as one value of the file
    // store. A file the store cannot hold is refused inside sha256_regular_file,
    // at the write, because nothing after the write can back it up.
    let (length, sha256) = sha256_regular_file(&canonical, None)?;
    let file_name = canonical
        .file_name()
        .and_then(|name| name.to_str())
        .map(Into::into);
    Ok((canonical, file_name, length, sha256))
}

/// Reconcile `local-file-refs.enc` against `main_frontier` on open, scrubbing any
/// uncommitted additions/removals from a prior crash and sweeping orphan temp files.
pub(crate) fn reconcile_on_open(runtime: &PackRuntime, main_frontier: u64) -> StorageResult<()> {
    let _guard = catalog_lock(runtime)?;
    let node = node_dir(runtime)?;
    sweep_temp_files(&node);
    let (mut catalog, had_legacy) = load_catalog(&node, &runtime.local_file_refs_key)?;
    if reconcile_entries(&mut catalog, main_frontier) || had_legacy {
        write_catalog(&node, &runtime.local_file_refs_key, &catalog, had_legacy)?;
    }
    Ok(())
}

/// Persist additions and removals bound to `before_main_frontier` before the main run commit.
/// Entries only take effect once `disk-run`'s frontier advances past `before_main_frontier`.
pub(crate) fn stage_for_commit(
    runtime: &PackRuntime,
    before_main_frontier: u64,
    plan: &SidecarPlan,
) -> StorageResult<bool> {
    if plan.is_empty() {
        return Ok(false);
    }
    let _guard = catalog_lock(runtime)?;
    let node = node_dir(runtime)?;
    let (mut catalog, had_legacy) = load_catalog(&node, &runtime.local_file_refs_key)?;
    if catalog.files.is_empty() && !had_legacy && !plan.has_additions() {
        return Ok(false);
    }
    let mut changed = had_legacy | reconcile_entries(&mut catalog, before_main_frontier);
    let mut has_removals = false;
    for op in &plan.ops {
        match op {
            SidecarOp::Remove(key) => {
                if let Some(entry) = catalog.files.get_mut(key) {
                    if entry.added_after_frontier == Some(before_main_frontier) {
                        catalog.files.remove(key);
                    } else {
                        entry.removed_after_frontier = Some(before_main_frontier);
                        has_removals = true;
                    }
                    changed = true;
                }
            }
            SidecarOp::Add(addition) => {
                let path_text = addition
                    .path
                    .to_str()
                    .ok_or_else(|| invalid("non-UTF-8 path"))?
                    .to_owned();
                catalog.files.insert(
                    addition.cas_key.clone(),
                    Entry {
                        path: path_text,
                        sha256: addition.sha256.clone(),
                        size_bytes: addition.size_bytes,
                        added_after_frontier: Some(before_main_frontier),
                        removed_after_frontier: None,
                    },
                );
                changed = true;
            }
        }
    }
    if changed {
        write_catalog(&node, &runtime.local_file_refs_key, &catalog, had_legacy)?;
    }
    Ok(has_removals)
}

/// Best-effort removal of the sidecar file when a committed deletion leaves no live references.
pub(crate) fn prune_if_empty(runtime: &PackRuntime, main_frontier: u64) {
    let Ok(_guard) = catalog_lock(runtime) else {
        return;
    };
    let Ok(node) = node_dir(runtime) else {
        return;
    };
    let Ok((mut catalog, had_legacy)) = load_catalog(&node, &runtime.local_file_refs_key) else {
        return;
    };
    catalog
        .files
        .retain(|_, entry| entry.is_live_at(main_frontier));
    if !catalog.files.is_empty() {
        return;
    }
    if let Err(error) = write_catalog(&node, &runtime.local_file_refs_key, &catalog, had_legacy) {
        tracing::warn!(%error, "could not prune empty local file reference catalog");
    }
}

/// Aggregate bytes of files currently referenced by path for this store.
pub(crate) fn referenced_bytes(runtime: &PackRuntime) -> u64 {
    let frontier = runtime.view.try_read().map_or_else(
        |_| runtime.physical.current_root().main.frontier(),
        |view| view.root.main.frontier(),
    );
    let Ok(_guard) = catalog_lock(runtime) else {
        return 0;
    };
    let Ok(node) = node_dir(runtime) else {
        return 0;
    };
    let Ok((catalog, _)) = load_catalog(&node, &runtime.local_file_refs_key) else {
        return 0;
    };
    catalog
        .files
        .values()
        .filter(|entry| entry.is_live_at(frontier))
        .fold(0u64, |acc, entry| acc.saturating_add(entry.size_bytes))
}

/// The referenced path of a record file, and whether a regular file of the
/// recorded size is still there. The bytes are not read, so a same-size edit
/// is seen only by a reader that checks the hash.
pub(crate) fn referenced_path(
    runtime: &PackRuntime,
    cas_key: &str,
    marker: &FileMarker,
) -> StorageResult<Option<(PathBuf, bool)>> {
    let frontier = ReadContext::current_main_frontier(runtime).unwrap_or_else(|| {
        runtime
            .view
            .read()
            .expect("local file ref read view")
            .root
            .main
            .frontier()
    });
    let entry = {
        let _guard = catalog_lock(runtime)?;
        load_catalog(&node_dir(runtime)?, &runtime.local_file_refs_key)?
            .0
            .files
            .remove(cas_key)
            .filter(|entry| entry.is_live_at(frontier))
    };
    let Some(entry) = entry else { return Ok(None) };
    if entry.sha256 != marker.sha256 || entry.size_bytes != marker.size_bytes {
        return Err(invalid(
            "local file reference does not match its record marker",
        ));
    }
    let path = PathBuf::from(&entry.path);
    let intact = fs::symlink_metadata(&path)
        .is_ok_and(|m| m.is_file() && !m.file_type().is_symlink() && m.len() == entry.size_bytes);
    Ok(Some((path, intact)))
}

fn read_verified_local_file(entry: &Entry) -> StorageResult<Vec<u8>> {
    if entry.size_bytes > LOCAL_FILE_INPUT_MEMORY_BYTES.min(MAX_RECORD_FILE_BYTES) {
        return Err(StorageError::write_limit(
            "local file exceeds in-memory cap",
        ));
    }
    let path = Path::new(&entry.path);
    let display = path.display();
    let mismatch = || invalid(format!("local file {display} marker mismatch"));
    let file = admit::open_nofollow_read(path)
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    let held = file
        .metadata()
        .map_err(|e| invalid(format!("local file {display}: {e}")))?;
    if !held.is_file() || held.len() != entry.size_bytes {
        return Err(mismatch());
    }
    let capacity = usize::try_from(held.len()).map_err(|_| mismatch())?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(capacity)
        .map_err(|_| StorageError::write_limit("alloc refused"))?;
    file.take(entry.size_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 == held.len() && sha256_hex(&bytes) == entry.sha256 {
        Ok(bytes)
    } else {
        bytes.zeroize();
        Err(mismatch())
    }
}
