//! Encrypted on-disk persistence and legacy migration for the local file reference catalog.

use super::invalid;
use crate::crypto::envelope::{decrypt_envelope_with_aad, encrypt_envelope_with_aad};
use crate::storage::disk_pack::admit;
use crate::storage::error::StorageResult;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::Path;
use zeroize::Zeroizing;

const CATALOG_FILE: &str = disk_format::layout::LOCAL_FILE_REFS_FILE;
const LEGACY_CATALOG_FILE: &str = disk_format::layout::LEGACY_LOCAL_FILE_REFS_FILE;
const CATALOG_AAD: &[u8] = disk_format::crypto::LOCAL_FILE_REFS_AAD;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    pub(super) path: String,
    pub(super) sha256: String,
    pub(super) size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) added_after_frontier: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) removed_after_frontier: Option<u64>,
}

impl Entry {
    pub(super) fn is_live_at(&self, frontier: u64) -> bool {
        self.added_after_frontier.is_none_or(|f| frontier > f)
            && self.removed_after_frontier.is_none_or(|f| frontier <= f)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Catalog {
    pub(super) version: u32,
    pub(super) files: BTreeMap<String, Entry>,
}

fn parse_catalog(bytes: &[u8]) -> StorageResult<Catalog> {
    let catalog: Catalog = serde_json::from_slice(bytes)
        .map_err(|e| invalid(format!("local file reference catalog unreadable: {e}")))?;
    (catalog.version == disk_format::versions::LOCAL_FILE_REFS_VERSION)
        .then_some(catalog)
        .ok_or_else(|| invalid("unsupported catalog version"))
}

fn read_file_nofollow(path: &Path) -> StorageResult<Option<Vec<u8>>> {
    let mut file = match admit::open_nofollow_read(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    Ok(Some(raw))
}

pub(super) fn load_catalog(node: &Path, key: &[u8; 32]) -> StorageResult<(Catalog, bool)> {
    let legacy_path = node.join(LEGACY_CATALOG_FILE);
    if let Some(raw) = read_file_nofollow(&node.join(CATALOG_FILE))? {
        let plain = Zeroizing::new(
            decrypt_envelope_with_aad(key, CATALOG_AAD, &raw)
                .map_err(|e| invalid(format!("local file reference catalog decrypt: {e}")))?,
        );
        return Ok((parse_catalog(&plain)?, legacy_path.try_exists()?));
    }
    if let Some(raw) = read_file_nofollow(&legacy_path)? {
        return Ok((parse_catalog(&raw)?, true));
    }
    Ok((
        Catalog {
            version: disk_format::versions::LOCAL_FILE_REFS_VERSION,
            files: BTreeMap::new(),
        },
        false,
    ))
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

pub(super) fn write_catalog(
    node: &Path,
    key: &[u8; 32],
    catalog: &Catalog,
    remove_legacy: bool,
) -> StorageResult<()> {
    let dest = node.join(CATALOG_FILE);
    let legacy = node.join(LEGACY_CATALOG_FILE);
    if catalog.files.is_empty() {
        remove_if_exists(&dest)?;
        if remove_legacy {
            remove_if_exists(&legacy)?;
        }
        return sync_dir(node);
    }
    let plain = Zeroizing::new(
        serde_json::to_vec(catalog)
            .map_err(|e| invalid(format!("local file reference catalog encode failed: {e}")))?,
    );
    let sealed = encrypt_envelope_with_aad(key, CATALOG_AAD, &plain)
        .map_err(|e| invalid(format!("local file reference catalog encrypt failed: {e}")))?;
    let tmp = node.join(format!("local-file-refs.{}.tmp", std::process::id()));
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
    if remove_legacy {
        remove_if_exists(&legacy)?;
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

/// Retain only entries live at `frontier` and drop settled pending-frontier tags.
/// Returns `true` when any entry was dropped or updated.
pub(super) fn reconcile_entries(catalog: &mut Catalog, frontier: u64) -> bool {
    let before_len = catalog.files.len();
    catalog.files.retain(|_, entry| entry.is_live_at(frontier));
    let mut changed = catalog.files.len() != before_len;
    for entry in catalog.files.values_mut() {
        if entry.added_after_frontier.take().is_some()
            || entry.removed_after_frontier.take().is_some()
        {
            changed = true;
        }
    }
    changed
}
