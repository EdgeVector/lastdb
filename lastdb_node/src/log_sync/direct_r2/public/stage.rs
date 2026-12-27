//! Stage verified snapshot files into a caller-owned native data directory.

use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use app_identity_crypto::hex_lower;
use cloud_log_storage::open_object;
use sha2::{Digest, Sha256};

use super::link::PublicLink;
use super::select::{self, SelectedSnapshot};
use crate::log_sync::direct_r2::{DirectRead, Fetch};

const MAX_IN_MEMORY_FILE: u64 = 128 * 1024 * 1024;
const SEALED_OVERHEAD_ALLOWANCE: usize = 64;

/// Materialize the selected snapshot into `data`. Never replaces an existing store.
///
/// # Errors
/// Refuses space, transport, or integrity failures; removes a partial tree on error.
pub(super) async fn into_dir(
    read: &DirectRead,
    link: &PublicLink,
    selected: &SelectedSnapshot,
    data: &Path,
) -> Result<(), String> {
    let manifest = &selected.manifest;
    validate_size(manifest)?;
    reserve(data, total_bytes(manifest)?)?;
    if let Err(error) = install_files(read, link, selected, data).await {
        let _ = remove_tree(data);
        return Err(error);
    }
    Ok(())
}

async fn install_files(
    read: &DirectRead,
    link: &PublicLink,
    selected: &SelectedSnapshot,
    data: &Path,
) -> Result<(), String> {
    let manifest = &selected.manifest;
    create_layout(data)?;
    for file in manifest
        .files
        .iter()
        .filter(|file| disk_format::layout::is_snapshot_native_path(&file.path))
    {
        let path = select::file_object(link, &manifest.generation, file)?;
        let max = max_bytes(file)? + SEALED_OVERHEAD_ALLOWANCE;
        let Fetch::Found(raw) = read.get(&path, max).await? else {
            return Err("direct R2 snapshot is missing a signed file dependency".into());
        };
        let plain = open_object(&path, &link.content_key, &raw.bytes)
            .map_err(|_| "cannot open a direct R2 snapshot file")?;
        verify_plain(file, &plain)?;
        if file.path == disk_format::layout::LAYOUT_FILE
            && !matches!(
                disk_format::snapshot::read_layout(&plain),
                disk_format::snapshot::Layout::Known
            )
        {
            return Err("direct R2 snapshot has an unknown or damaged native layout".into());
        }
        let mut target = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .open(data.join(&file.path))
            .map_err(|error| error.to_string())?;
        target
            .write_all(&plain)
            .and_then(|()| target.sync_all())
            .map_err(|error| error.to_string())?;
    }
    sync_layout(data)
}

fn validate_size(manifest: &cloud_log_storage::DirectSnapshotManifest) -> Result<(), String> {
    for file in &manifest.files {
        max_bytes(file)?;
    }
    Ok(())
}

fn total_bytes(manifest: &cloud_log_storage::DirectSnapshotManifest) -> Result<u64, String> {
    manifest.files.iter().try_fold(0u64, |sum, file| {
        sum.checked_add(file.bytes)
            .ok_or_else(|| "direct R2 snapshot bytes overflow".to_owned())
    })
}

fn max_bytes(file: &relay_protocol::SnapshotFileEntry) -> Result<usize, String> {
    if file.bytes > MAX_IN_MEMORY_FILE {
        return Err("a direct R2 snapshot file exceeds the staged transfer limit".into());
    }
    usize::try_from(file.bytes).map_err(|_| "invalid direct R2 snapshot file length".into())
}

fn verify_plain(file: &relay_protocol::SnapshotFileEntry, bytes: &[u8]) -> Result<(), String> {
    if bytes.len() as u64 != file.bytes || hex_lower(&Sha256::digest(bytes)) != file.blob_id {
        return Err("a direct R2 snapshot file differs from its signed manifest".into());
    }
    Ok(())
}

fn reserve(data: &Path, total: u64) -> Result<(), String> {
    if data
        .ancestors()
        .find(|folder| folder.exists())
        .and_then(|folder| rustix::fs::statvfs(folder).ok())
        .is_some_and(|stats| stats.f_bavail.saturating_mul(stats.f_frsize) < total)
    {
        return Err("not enough free space to stage the direct R2 snapshot".into());
    }
    if data.exists() {
        if data
            .read_dir()
            .map_err(|error| error.to_string())?
            .next()
            .is_some()
        {
            return Err("direct R2 public staging directory is not empty".into());
        }
        return Ok(());
    }
    if let Some(folder) = data.parent() {
        std::fs::create_dir_all(folder).map_err(|error| error.to_string())?;
    }
    std::fs::create_dir(data).map_err(|error| error.to_string())
}

fn create_layout(data: &Path) -> Result<(), String> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt as _};
    let mut home_format = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(disk_format::layout::PRIVATE_FILE_MODE)
        .open(data.join(disk_format::layout::HOME_FORMAT_FILE))
        .map_err(|error| error.to_string())?;
    home_format
        .write_all(disk_format::versions::HOME_FORMAT_BYTES)
        .and_then(|()| home_format.sync_all())
        .map_err(|error| error.to_string())?;
    for name in disk_format::layout::SNAPSHOT_RUN_ROOTS {
        let home = data.join(name);
        std::fs::DirBuilder::new()
            .mode(disk_format::layout::DIR_MODE)
            .create(&home)
            .map_err(|error| error.to_string())?;
        std::fs::DirBuilder::new()
            .mode(disk_format::layout::DIR_MODE)
            .create(home.join(disk_format::binary::RUNS_DIR))
            .map_err(|error| error.to_string())?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .open(home.join(disk_format::layout::LOCK_FILE))
            .and_then(|file| file.sync_all())
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn sync_layout(data: &Path) -> Result<(), String> {
    use std::fs::File;
    for name in disk_format::layout::SNAPSHOT_RUN_ROOTS {
        File::open(data.join(name).join(disk_format::binary::RUNS_DIR))
            .and_then(|file| file.sync_all())
            .map_err(|error| error.to_string())?;
        File::open(data.join(name))
            .and_then(|file| file.sync_all())
            .map_err(|error| error.to_string())?;
    }
    File::open(data)
        .and_then(|file| file.sync_all())
        .map_err(|error| error.to_string())
}

fn remove_tree(path: &Path) -> std::io::Result<()> {
    if path.exists() {
        std::fs::remove_dir_all(path)?;
    }
    Ok(())
}
