//! Materialize signed snapshot files into a new, unpublished native data directory.

use os_compat::unix::fs::OpenOptionsExt;
use std::fs::OpenOptions;
use std::io::{Read, Seek, Write};

use cloud_log_storage::{snapshot_file_id, WriteTarget};
use fold_db::crypto::unified::derive;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use relay_protocol::SnapshotFileEntry;
use sha2::Sha256;
use std::path::Path;

use super::{
    attachment_index, decode_hex32, native_list, DirectRead, DirectSnapshotManifest, ObjectKey,
    OwnedDatabase,
};
use super::{db_key, hex_lower, native, open_object, seal_object, validate_native};
use super::{Manifest, SelectedSnapshot, SnapshotScope};
use crate::log_sync::personal::attachment_publish::Index;
use crate::log_sync::personal::attachment_restore;
use sha2::Digest;

// The direct transport currently returns Vec<u8>. Keep the owner-only staged path bounded;
// larger native files require a verified streaming transport, not a larger unbounded GET.
const MAX_IN_MEMORY_FILE: u64 = 128 * 1024 * 1024;
/// Small files installed at once. Together they hold at most [`MAX_IN_MEMORY_FILE`].
const FILES_AT_ONCE: usize = 16;
const SEALED_OVERHEAD_ALLOWANCE: usize = 64;
const NONCE: &str = "lastdb/direct-snapshot-file-nonce/v1";

fn max_bytes(file: &SnapshotFileEntry) -> Result<usize, String> {
    if file.bytes > MAX_IN_MEMORY_FILE {
        return Err("a direct R2 snapshot file exceeds the staged transfer limit".into());
    }
    usize::try_from(file.bytes).map_err(|_| "invalid direct R2 snapshot file length".into())
}

fn verify_plain(file: &SnapshotFileEntry, bytes: &[u8]) -> Result<(), String> {
    if bytes.len() as u64 != file.bytes || hex_lower(&Sha256::digest(bytes)) != file.blob_id {
        return Err("a direct R2 snapshot file differs from its signed manifest".into());
    }
    Ok(())
}

/// The bytes of a native file of `cut`.
fn read_native(cut: &DatabaseSnapshot, file: &SnapshotFileEntry) -> Result<Vec<u8>, String> {
    if !native::is_native(&file.path) {
        return Err("a direct R2 snapshot tried to publish an unrecognized source path".into());
    }
    let mut plain = Vec::with_capacity(max_bytes(file)?);
    // Pinned marker handles share their offset with the inventory reader.
    // Start at byte zero even on a second preparation of this same cut.
    let mut source = cut
        .open_file(Path::new(&file.path))
        .map_err(|error| error.to_string())?;
    source.rewind().map_err(|error| error.to_string())?;
    source
        .take(file.bytes + 1)
        .read_to_end(&mut plain)
        .map_err(|error| error.to_string())?;
    Ok(plain)
}

/// Where the sealed `object` of a snapshot file goes under an optional prefix.
pub(super) fn target_of_at(
    locator: &str,
    prefix: Option<&str>,
    id: &str,
    generation: &str,
    object: &ObjectKey,
) -> Result<WriteTarget, String> {
    let name = object.as_str().rsplit('/').next();
    let target = WriteTarget::SnapshotFile {
        database_id: id.to_owned(),
        generation: generation.to_owned(),
        file_id: name.ok_or("missing snapshot file ID")?.to_owned(),
    };
    if target.key_at(locator, prefix)? != *object {
        return Err("wrong snapshot path".into());
    }
    Ok(target)
}

/// Whether a reader fetches `file` from this storage. The attachments that a snapshot also
/// lists stay on the attachment relay.
pub(super) fn is_stored(file: &SnapshotFileEntry) -> bool {
    native::is_native(&file.path) || file.path == attachment_index::PATH
}

impl SnapshotScope<'_> {
    /// Seal a frozen native file by its opaque digest-derived key.
    pub(in crate::log_sync) fn prepare_file(
        &self,
        id: &str,
        generation: &str,
        cut: &DatabaseSnapshot,
        file: &SnapshotFileEntry,
    ) -> Result<(ObjectKey, Vec<u8>), String> {
        let plain = read_native(cut, file)?;
        self.seal_file(id, generation, file, &plain)
    }

    /// Seal the bytes that `file` lists. The key and the name of the object follow from those
    /// bytes, so the nonce can too: a retry sends the same object again, without a journal.
    pub(super) fn seal_file(
        &self,
        id: &str,
        generation: &str,
        file: &SnapshotFileEntry,
        plain: &[u8],
    ) -> Result<(ObjectKey, Vec<u8>), String> {
        verify_plain(file, plain)?;
        let key = db_key(self.seed, id)?;
        let path = self.file_path(id, generation, &key, file)?;
        let bound = derive(&*key, NONCE, path.as_str().as_bytes());
        let nonce = bound.first_chunk().ok_or("short nonce")?;
        let sealed = seal_object(&path, &key, plain, *nonce).map_err(|error| error.to_string())?;
        Ok((path, sealed))
    }

    /// Stage complete verified files into a caller-owned scratch location. The caller
    /// verifies native heads and adoption before atomically publishing the enclosing home.
    /// This function never replaces a local store, deletes a prior home, or touches its spool.
    pub(in crate::log_sync) async fn stage(
        &self,
        reader: &DirectRead,
        owned: &OwnedDatabase,
        selected: &SelectedSnapshot,
        data: &Path,
    ) -> Result<(), String> {
        let key = db_key(self.seed, &owned.database_id)?;
        stage_with_key_at(
            reader,
            &self.locator,
            self.prefix(),
            &key,
            owned,
            selected,
            data,
        )
        .await
    }

    fn file_path(
        &self,
        id: &str,
        generation: &str,
        key: &[u8; 32],
        file: &SnapshotFileEntry,
    ) -> Result<ObjectKey, String> {
        file_path_at(&self.locator, self.prefix(), id, generation, key, file)
    }
}

/// Stage a verified snapshot under an optional active snapshot prefix.
pub(in crate::log_sync) async fn stage_with_key_at(
    reader: &DirectRead,
    locator: &str,
    prefix: Option<&str>,
    key: &[u8; 32],
    owned: &OwnedDatabase,
    selected: &SelectedSnapshot,
    data: &Path,
) -> Result<(), String> {
    let manifest = &selected.manifest;
    if manifest.creation_id != owned.creation_id {
        return Err("direct R2 staging was requested for another database creation".into());
    }
    validate_native(manifest)?;
    let mut stored = manifest.files.iter().filter(|file| is_stored(file));
    let total = stored.try_fold(0u64, |sum, file| {
        max_bytes(file)?;
        sum.checked_add(file.bytes)
            .ok_or("direct R2 snapshot bytes overflow".to_owned())
    })?;
    if data
        .ancestors()
        .find(|folder| folder.exists())
        .and_then(|folder| rustix::fs::statvfs(folder).ok())
        .is_some_and(|stats| stats.f_bavail.saturating_mul(stats.f_frsize) < total)
    {
        return Err("not enough free space to stage the direct R2 snapshot".into());
    }
    native::reserve_destination(data).map_err(|error| error.to_string())?;
    if let Err(error) = install_files(
        reader,
        locator,
        prefix,
        key,
        &owned.database_id,
        manifest,
        data,
    )
    .await
    {
        let _ = native::remove_tree(data);
        return Err(error);
    }
    Ok(())
}

async fn install_files(
    reader: &DirectRead,
    locator: &str,
    prefix: Option<&str>,
    key: &[u8; 32],
    id: &str,
    manifest: &DirectSnapshotManifest,
    data: &Path,
) -> Result<(), String> {
    let list = native_list(manifest);
    let linked = list.version == attachment_index::VERSION;
    if linked {
        native::create_record_layout(data)
    } else {
        native::create_layout(data)
    }
    .map_err(|error| error.to_string())?;
    let mut running = FuturesUnordered::new();
    let mut installed = Ok(());
    let mut bytes = 0;
    for file in manifest
        .files
        .iter()
        .filter(|file| native::is_native(&file.path))
    {
        // Each file is in memory until it is written.
        while installed.is_ok()
            && (running.len() == FILES_AT_ONCE || bytes + file.bytes > MAX_IN_MEMORY_FILE)
        {
            let Some((size, result)) = running.next().await else {
                break;
            };
            bytes -= size;
            installed = result;
        }
        if installed.is_err() {
            break;
        }
        bytes += file.bytes;
        let object = file_path_at(locator, prefix, id, &manifest.generation, key, file);
        running.push(
            async move {
                let result = install_file(reader, object, *key, file.clone(), data).await;
                (file.bytes, result)
            }
            .boxed(),
        );
    }
    // The caller removes `data` after a failure, so nothing may write there any more.
    while let Some((_, result)) = running.next().await {
        installed = installed.and(result);
    }
    installed?;
    if linked {
        let (rows, index) = fetch_index_at(
            reader,
            locator,
            prefix,
            key,
            id,
            &manifest.generation,
            &list,
        )
        .await?;
        attachment_restore::install_index(data, key, !rows.is_empty(), index).await?;
    }
    attachment_restore::protect(data, key).await?;
    native::sync_layout(data).map_err(|error| error.to_string())
}

/// Fetch the attachment index that `list` names, and check it against that list.
pub(super) async fn fetch_index_at(
    reader: &DirectRead,
    locator: &str,
    prefix: Option<&str>,
    key: &[u8; 32],
    id: &str,
    generation: &str,
    list: &Manifest,
) -> Result<Index, String> {
    let file = list
        .files
        .iter()
        .find(|file| file.path == attachment_index::PATH)
        .ok_or("direct R2 snapshot has no attachment index")?;
    let object = file_path_at(locator, prefix, id, generation, key, file)?;
    let raw = fetch(reader, &object, file).await?;
    let bytes = open_object(&object, key, &raw).map_err(|error| error.to_string())?;
    let rows = attachment_index::verify(id, key, list, &bytes)?;
    Ok((rows, bytes))
}

/// Whether the sealed `raw` holds the bytes that `file` lists.
pub(super) fn opens(
    object: &ObjectKey,
    key: &[u8; 32],
    file: &SnapshotFileEntry,
    raw: &[u8],
) -> bool {
    open_object(object, key, raw).is_ok_and(|plain| verify_plain(file, &plain).is_ok())
}

pub(super) async fn fetch(
    reader: &DirectRead,
    object: &ObjectKey,
    file: &SnapshotFileEntry,
) -> Result<Vec<u8>, String> {
    let max = max_bytes(file)? + SEALED_OVERHEAD_ALLOWANCE;
    let crate::log_sync::direct_r2::Fetch::Found(raw) = reader.get(object, max).await? else {
        return Err("direct R2 snapshot is missing a signed file dependency".into());
    };
    Ok(raw.bytes)
}

/// Fetch, check and write one file.
async fn install_file(
    reader: &DirectRead,
    object: Result<ObjectKey, String>,
    key: [u8; 32],
    file: SnapshotFileEntry,
    data: &Path,
) -> Result<(), String> {
    let object = object?;
    let raw = fetch(reader, &object, &file).await?;
    let target = data.join(&file.path);
    tokio::task::spawn_blocking(move || write_file(&object, &key, &file, &raw, &target))
        .await
        .map_err(|_| "the snapshot file worker stopped".to_owned())?
}

fn write_file(
    object: &ObjectKey,
    key: &[u8; 32],
    file: &SnapshotFileEntry,
    sealed: &[u8],
    target: &Path,
) -> Result<(), String> {
    let plain = open_object(object, key, sealed).map_err(|error| error.to_string())?;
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
        .open(target)
        .map_err(|error| error.to_string())?;
    target
        .write_all(&plain)
        .and_then(|()| target.sync_all())
        .map_err(|error| error.to_string())
}

fn file_path_at(
    locator: &str,
    prefix: Option<&str>,
    id: &str,
    generation: &str,
    key: &[u8; 32],
    file: &SnapshotFileEntry,
) -> Result<ObjectKey, String> {
    let digest = decode_hex32(&file.blob_id).ok_or("invalid direct R2 snapshot file checksum")?;
    crate::log_sync::direct_r2::paths::snapshot_file_key(
        locator,
        id,
        generation,
        &snapshot_file_id(key, &digest),
        prefix,
    )
}
