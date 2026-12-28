//! Encrypted on-disk persistence for the local file reference catalog.

use super::{invalid, SidecarOp, SidecarPlan};
use crate::crypto::envelope::{decrypt_envelope_with_aad, encrypt_envelope_with_aad};
use crate::storage::disk_pack::admit;
use crate::storage::error::{StorageError, StorageResult};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use zeroize::Zeroizing;

pub(super) use disk_format::dto_ops::{
    LocalFileRefEntryFile as Entry, LocalFileRefsCatalogFile as Catalog,
};

const CATALOG_FILE: &str = disk_format::layout::LOCAL_FILE_REFS_FILE;
const CATALOG_AAD: &[u8] = disk_format::crypto::STORE_FILE_REFS_LABEL.as_bytes();

pub(in crate::storage) struct LocalFileRefsState {
    lock: Mutex<()>,
    key: Zeroizing<[u8; 32]>,
    cache: RwLock<Option<Arc<Catalog>>>,
}

impl LocalFileRefsState {
    pub(in crate::storage) fn new(key: Zeroizing<[u8; 32]>) -> Self {
        Self {
            lock: Mutex::new(()),
            key,
            cache: RwLock::new(None),
        }
    }

    pub(super) fn lock(&self) -> StorageResult<MutexGuard<'_, ()>> {
        self.lock
            .lock()
            .map_err(|_| StorageError::backend("local file reference catalog lock"))
    }

    pub(super) fn key(&self) -> &[u8; 32] {
        &self.key
    }

    pub(super) fn cached(&self) -> Option<Arc<Catalog>> {
        self.cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(super) fn store_cache(&self, catalog: Catalog) -> Arc<Catalog> {
        let shared = Arc::new(catalog);
        let mut guard = self
            .cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(Arc::clone(&shared));
        shared
    }

    pub(super) fn clear_cache(&self) {
        let mut guard = self
            .cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = None;
    }

    pub(super) fn read_catalog(
        &self,
        node: impl FnOnce() -> StorageResult<PathBuf>,
    ) -> StorageResult<Arc<Catalog>> {
        if let Some(catalog) = self.cached() {
            return Ok(catalog);
        }
        let _guard = self.lock()?;
        if let Some(catalog) = self.cached() {
            return Ok(catalog);
        }
        let dir = node()?;
        let catalog = load_catalog(&dir, self.key())?;
        Ok(self.store_cache(catalog))
    }

    pub(super) fn load_for_write(&self, node: &Path) -> StorageResult<Catalog> {
        if let Some(cached) = self.cached() {
            return Ok((*cached).clone());
        }
        let catalog = load_catalog(node, self.key())?;
        self.store_cache(catalog.clone());
        Ok(catalog)
    }

    pub(super) fn write_and_cache(&self, node: &Path, catalog: Catalog) -> StorageResult<()> {
        if let Err(err) = write_catalog(node, self.key(), &catalog) {
            self.clear_cache();
            return Err(err);
        }
        self.store_cache(catalog);
        Ok(())
    }
}

pub(super) fn empty_catalog() -> Catalog {
    Catalog {
        version: disk_format::versions::LOCAL_FILE_REFS_VERSION,
        files: BTreeMap::new(),
    }
}

fn parse_catalog(bytes: &[u8]) -> StorageResult<Catalog> {
    let catalog: Catalog = serde_json::from_slice(bytes)
        .map_err(|e| invalid(format!("local file reference catalog unreadable: {e}")))?;
    (catalog.version == disk_format::versions::LOCAL_FILE_REFS_VERSION)
        .then_some(catalog)
        .ok_or_else(|| invalid("unsupported catalog version"))
}

fn read_file_nofollow(path: &Path) -> StorageResult<Option<Vec<u8>>> {
    let file = match admit::open_nofollow_read(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let held = file.metadata()?;
    if !held.is_file() {
        return Err(invalid(
            "local file reference catalog must be a regular file",
        ));
    }
    let mut raw = Vec::new();
    file.take(held.len().saturating_add(1))
        .read_to_end(&mut raw)?;
    if raw.len() as u64 != held.len() {
        return Err(invalid("local file reference catalog changed during read"));
    }
    Ok(Some(raw))
}

pub(super) fn load_catalog(node: &Path, key: &[u8; 32]) -> StorageResult<Catalog> {
    read_catalog(node, key).map(|(catalog, _)| catalog)
}

/// Keep the exact authenticated envelope when preserving a first cut.
pub(super) fn read_catalog(
    node: &Path,
    key: &[u8; 32],
) -> StorageResult<(Catalog, Option<Vec<u8>>)> {
    let Some(raw) = read_file_nofollow(&node.join(CATALOG_FILE))? else {
        return Ok((empty_catalog(), None));
    };
    let plain = Zeroizing::new(
        decrypt_envelope_with_aad(key, CATALOG_AAD, &raw)
            .map_err(|e| invalid(format!("local file reference catalog decrypt: {e}")))?,
    );
    Ok((parse_catalog(&plain)?, Some(raw)))
}

fn remove_if_exists(path: &Path) -> StorageResult<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        res => Ok(res?),
    }
}

fn sync_dir(dir: &Path) -> StorageResult<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub(super) fn write_catalog(node: &Path, key: &[u8; 32], catalog: &Catalog) -> StorageResult<()> {
    let dest = node.join(CATALOG_FILE);
    if catalog.files.is_empty() {
        remove_if_exists(&dest)?;
        return sync_dir(node);
    }
    let plain = Zeroizing::new(
        serde_json::to_vec(catalog)
            .map_err(|e| invalid(format!("local file reference catalog encode failed: {e}")))?,
    );
    let sealed = encrypt_envelope_with_aad(key, CATALOG_AAD, &plain)
        .map_err(|e| invalid(format!("local file reference catalog encrypt failed: {e}")))?;
    let tmp = node.join(format!("local-file-refs.{}.tmp", os_compat::process_id()));
    let write_res = (|| -> StorageResult<()> {
        let mut file = admit::open_private_write(&tmp, false)?;
        file.write_all(&sealed)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &dest)?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    sync_dir(node)
}

pub(super) fn sweep_temp_files(node: &Path) {
    let Ok(entries) = fs::read_dir(node) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with("local-file-refs.") && name.ends_with(".tmp") {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// True when `entry` is live at `committed_frontier` or remains visible to an
/// active reader pinned at or after `min_active_frontier` (`<= committed_frontier`).
pub(super) fn entry_needed(
    entry: &Entry,
    committed_frontier: u64,
    min_active_frontier: u64,
) -> bool {
    if entry
        .added_after_head
        .is_some_and(|added| added >= committed_frontier)
    {
        return false;
    }
    match entry.removed_after_head {
        Some(removed) if removed < committed_frontier => {
            min_active_frontier <= removed
                && entry.added_after_head.is_none_or(|added| removed > added)
        }
        _ => true,
    }
}

/// Scrub uncommitted pending-frontier tags against `committed_frontier`, drop
/// committed removals no longer visible to any reader at or above
/// `min_active_frontier`, and clear settled tags.
/// Returns `true` when any entry was dropped or updated.
pub(super) fn reconcile_entries(
    catalog: &mut Catalog,
    committed_frontier: u64,
    min_active_frontier: u64,
) -> bool {
    let min_active = min_active_frontier.min(committed_frontier);
    let before_len = catalog.files.len();
    catalog
        .files
        .retain(|_, entry| entry_needed(entry, committed_frontier, min_active));
    let mut changed = catalog.files.len() != before_len;
    for entry in catalog.files.values_mut() {
        if entry
            .removed_after_head
            .is_some_and(|removed| removed >= committed_frontier)
        {
            entry.removed_after_head = None;
            changed = true;
        }
        if entry
            .added_after_head
            .is_some_and(|added| added < min_active)
        {
            entry.added_after_head = None;
            changed = true;
        }
    }
    changed
}

/// Apply staged additions and removals against `before_main_frontier`.
/// Returns `(changed, has_removals)`.
pub(super) fn apply_plan_ops(
    catalog: &mut Catalog,
    before_main_frontier: u64,
    plan: &SidecarPlan,
) -> StorageResult<(bool, bool)> {
    let mut changed = false;
    let mut has_removals = false;
    for op in &plan.ops {
        match op {
            SidecarOp::Inherit {
                from,
                to,
                sha256,
                size_bytes,
            } => {
                // Only a local link can be inherited. Never take a path
                // from a peer. The read path verifies the actual bytes
                // and falls back to the new signed source if necessary.
                let Some(entry) = catalog.files.get(from).filter(|entry| {
                    entry.removed_after_head.is_none()
                        && &entry.blob_id == sha256
                        && &entry.size_bytes == size_bytes
                        && Path::new(&entry.path).is_absolute()
                }) else {
                    continue;
                };
                if catalog.files.contains_key(to) {
                    return Err(invalid("a repaired file already has a local reference"));
                }
                let mut next = entry.clone();
                next.added_after_head = Some(before_main_frontier);
                catalog.files.insert(to.clone(), next);
                changed = true;
            }
            SidecarOp::Remove(key) => {
                if let Some(entry) = catalog.files.get_mut(key) {
                    if entry.added_after_head == Some(before_main_frontier) {
                        catalog.files.remove(key);
                        changed = true;
                    } else if entry.removed_after_head.is_none() {
                        entry.removed_after_head = Some(before_main_frontier);
                        has_removals = true;
                        changed = true;
                    } else {
                        has_removals = true;
                    }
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
                        blob_id: addition.sha256.clone(),
                        size_bytes: addition.size_bytes,
                        added_after_head: Some(before_main_frontier),
                        removed_after_head: None,
                    },
                );
                changed = true;
            }
        }
    }
    Ok((changed, has_removals))
}
