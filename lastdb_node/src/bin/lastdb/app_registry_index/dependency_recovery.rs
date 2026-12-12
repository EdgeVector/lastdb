//! The dependency transaction journal: written before a plan activates, and read back by
//! `recover` to put every app of an interrupted plan back as it was.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use disk_format::dto_home::DependencyTransactionEntryFile as Original;

use super::managed::{self, ManagedAppReceiptFile};
use super::managed_manifest;
use super::str_err;

pub(super) fn journal_path() -> Result<PathBuf, String> {
    Ok(managed::apps_root()?.join(disk_format::layout::DEPENDENCY_TRANSACTION_FILE))
}

pub(super) fn write_journal(originals: &[Original]) -> Result<(), String> {
    let path = journal_path()?;
    let tmp = path.with_extension(format!("new-{}", std::process::id()));
    let mut options = File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(disk_format::layout::PRIVATE_FILE_MODE);
    }
    let mut file = options.open(&tmp).map_err(str_err)?;
    let bytes = serde_json::to_vec(originals).map_err(str_err)?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(str_err)?;
    fs::rename(tmp, path).map_err(str_err)
}

/// Called with the app-set lock held, before a new operation reads its state.
pub(crate) fn recover(home: &Path) -> Result<(), String> {
    let path = journal_path()?;
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(str_err(e)),
    };
    let originals: Vec<Original> = serde_json::from_slice(&bytes).map_err(str_err)?;
    for original in &originals {
        restore(original, home)?;
    }
    fs::remove_file(path).map_err(str_err)
}

fn restore(original: &Original, home: &Path) -> Result<(), String> {
    let root = managed::app_root(&original.app)?;
    let versions_dir = root.join(disk_format::layout::MANAGED_VERSIONS_DIR);
    let active_before = fs::read_link(root.join("current")).ok();
    if let Some(target) = &original.current {
        if !target.starts_with(&versions_dir) {
            return Err("recovery target is outside the app version directory".into());
        }
        let valid_receipt = managed::receipt(target)
            .ok()
            .filter(|receipt| receipt.app_id == original.app);
        if active_before.as_deref() == Some(target.as_path()) {
            // `current` already matches `original.current` (either untouched or flipped back
            // by `undo_activation`). Reconcile the daemon grant without running
            // `managed::activate` / `probe`, so a failed grant rollback in `undo_activation`
            // cannot leak an expanded grant when recovery clears the journal.
            reconcile_prior_grant(home, &original.app, valid_receipt.as_ref())?;
        } else if let Some(receipt) = valid_receipt.as_ref() {
            managed::activate(&root, target, home, receipt)?;
        } else {
            // Unregister any partial new grant before flipping `current` back so a
            // transient daemon failure keeps `active_before != original.current` and
            // retries grant revocation on the next `recover()` call.
            super::register_grant::unregister(home, &original.app)?;
            managed_manifest::flip(&root.join("current"), target)?;
        }
    } else {
        unlink(&root.join("current"))?;
        super::register_grant::unregister(home, &original.app)?;
    }
    managed_manifest::restore(&original.commands)?;
    if let Some(target) = &original.previous {
        managed_manifest::flip(&root.join("previous"), target)?;
    } else {
        unlink(&root.join("previous"))?;
    }
    if original.stage.parent() == Some(root.as_path()) {
        let _ = fs::remove_dir_all(&original.stage);
    }
    if let Some(orphan) = active_before.filter(|dir| {
        Some(dir) != original.current.as_ref()
            && Some(dir) != original.previous.as_ref()
            && dir.parent() == Some(versions_dir.as_path())
    }) {
        let _ = fs::remove_dir_all(orphan);
    }
    Ok(())
}

fn reconcile_prior_grant(
    home: &Path,
    app: &str,
    prior: Option<&ManagedAppReceiptFile>,
) -> Result<(), String> {
    if let Some(receipt) = prior.filter(|receipt| receipt.listing.access.is_some()) {
        super::register_grant::register(home, receipt)
    } else {
        super::register_grant::unregister(home, app)?;
        Ok(())
    }
}

fn unlink(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(str_err(e)),
    }
}
