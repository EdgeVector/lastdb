//! The manifest of a snapshot: the native files of the paused database, by digest.
//!
//! The files are the files of the store as they are on disk. They are already
//! encrypted at rest (AES-256-GCM, with keys derived from the node seed), so
//! the manifest lists them by path, length and SHA-256 and nothing seals them
//! again. The manifest itself holds no key and no record: it is a blob on the
//! relay, and the `snapshot` entry names it by digest and length.

use os_compat::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::collections::BTreeSet;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Seek};
use std::path::Path;

use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
pub(super) use relay_protocol::{
    SnapshotFileEntry as FileEntry, SnapshotManifest as Manifest, MANIFEST_LIMIT,
};
use sha2::{Digest, Sha256};

/// Hash every file of the paused database, one at a time and in chunks.
#[cfg(feature = "direct-r2-dev")]
pub(super) fn inventory(cut: &DatabaseSnapshot) -> Result<Vec<FileEntry>, String> {
    collect(cut, false)
}

/// Never send an encrypted file-store run as part of a cloud snapshot.
pub(super) fn cloud_inventory(
    cut: &DatabaseSnapshot,
    has_references: bool,
) -> Result<(Vec<FileEntry>, bool), String> {
    let linked = has_references
        || cut
            .files()
            .map_err(|error| error.to_string())?
            .iter()
            .any(|(path, _)| {
                path.starts_with(
                    Path::new(disk_format::layout::CAS_DIR).join(disk_format::binary::RUNS_DIR),
                )
            });
    Ok((collect(cut, linked)?, linked))
}

fn collect(cut: &DatabaseSnapshot, linked: bool) -> Result<Vec<FileEntry>, String> {
    let listed = cut.files().map_err(|error| error.to_string())?;
    let mut entries = Vec::with_capacity(listed.len());
    for (path, len) in listed {
        if linked && path.starts_with(disk_format::layout::CAS_DIR) {
            continue;
        }
        let name = path.to_str().ok_or("a snapshot path is not UTF-8")?;
        let mut file = cut.open_file(&path).map_err(|error| error.to_string())?;
        file.rewind().map_err(|error| error.to_string())?;
        let mut hash = Sha256::new();
        let bytes = std::io::copy(&mut (&mut file).take(len + 1), &mut hash)
            .map_err(|error| error.to_string())?;
        if bytes != len {
            return Err("a snapshot source file changed its length".into());
        }
        entries.push(FileEntry {
            path: name.to_owned(),
            bytes,
            blob_id: app_identity_crypto::hex_lower(&hash.finalize()),
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    validate_files(&entries, linked)?;
    Ok(entries)
}

/// Check the manifest structure (version, counts, digests) and native store completeness.
pub(super) fn validate_native(manifest: &Manifest) -> Result<(), String> {
    manifest.validate_structure()?;
    let linked = manifest.version == super::attachment_index::VERSION;
    if linked
        && !manifest
            .files
            .iter()
            .any(|f| f.path == super::attachment_index::PATH)
    {
        return Err("the snapshot has no attachment index".into());
    }
    validate_native_paths(&manifest.files, linked)
}

/// Refuse a file list this build would write that is not structurally valid, not exactly the
/// native files of a store, or over the writer's file cap.
fn validate_files(files: &[FileEntry], linked: bool) -> Result<(), String> {
    if files.len() > relay_protocol::MAX_MANIFEST_FILES {
        return Err("a snapshot lists too many files".into());
    }
    relay_protocol::validate_entries_structure(files)?;
    if !files.iter().all(|entry| is_native(&entry.path)) {
        return Err("a snapshot of this build lists a file that is not native".into());
    }
    validate_native_paths(files, linked)
}

/// Whether this build installs the file: one of the native files of a store.
pub(super) fn is_native(path: &str) -> bool {
    disk_format::layout::is_snapshot_native_path(path)
}

/// Refuse a file list that lacks a native file of a store, repeats a path, or names a path that
/// does not fit (S4). A path this build does not know that fits is skipped: not installed.
fn validate_native_paths(files: &[FileEntry], linked: bool) -> Result<(), String> {
    let mut paths = BTreeSet::new();
    for entry in files {
        if linked && Path::new(&entry.path).starts_with(disk_format::layout::CAS_DIR) {
            return Err("a file reference snapshot also contains a native file store".into());
        }
        let known = is_native(&entry.path);
        if !(known || disk_format::layout::snapshot_path_fits(&entry.path))
            || !paths.insert(entry.path.as_str())
        {
            return Err("a snapshot lists an unexpected or repeated file".into());
        }
    }
    let complete = disk_format::layout::SNAPSHOT_REQUIRED_FILES
        .iter()
        .filter(|path| !linked || !Path::new(**path).starts_with(disk_format::layout::CAS_DIR))
        .all(|required| paths.contains(required));
    if complete {
        Ok(())
    } else {
        Err("a snapshot lacks native database metadata".into())
    }
}

/// Reserve a fresh destination for this restore. The folder of the database holds it, and a
/// fresh home has no such folder yet.
pub(super) fn reserve_destination(destination: &Path) -> std::io::Result<()> {
    if let Some(folder) = destination.parent() {
        DirBuilder::new()
            .recursive(true)
            .mode(disk_format::layout::DIR_MODE)
            .create(folder)?;
    }
    DirBuilder::new()
        .mode(disk_format::layout::DIR_MODE)
        .create(destination)
}

/// Make the store layout inside the reserved directory, with the home format file of this
/// build: a snapshot holds no home format, and the restoring build reads the files.
pub(super) fn create_layout(destination: &Path) -> std::io::Result<()> {
    create_roots(destination, false)
}

pub(super) fn create_record_layout(destination: &Path) -> std::io::Result<()> {
    create_roots(destination, true)
}

fn create_roots(destination: &Path, linked: bool) -> std::io::Result<()> {
    let mut home_format = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(disk_format::layout::PRIVATE_FILE_MODE)
        .open(destination.join(disk_format::layout::HOME_FORMAT_FILE))?;
    std::io::Write::write_all(&mut home_format, disk_format::versions::HOME_FORMAT_BYTES)?;
    home_format.sync_all()?;
    for name in disk_format::layout::SNAPSHOT_RUN_ROOTS {
        if linked && name == disk_format::layout::CAS_DIR {
            continue;
        }
        let home = destination.join(name);
        DirBuilder::new()
            .mode(disk_format::layout::DIR_MODE)
            .create(&home)?;
        DirBuilder::new()
            .mode(disk_format::layout::DIR_MODE)
            .create(home.join(disk_format::binary::RUNS_DIR))?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .open(home.join(disk_format::layout::LOCK_FILE))?
            .sync_all()?;
    }
    Ok(())
}

/// Make the installed layout durable.
pub(super) fn sync_layout(destination: &Path) -> std::io::Result<()> {
    for name in disk_format::layout::SNAPSHOT_RUN_ROOTS {
        File::open(destination.join(name).join(disk_format::binary::RUNS_DIR))?.sync_all()?;
        File::open(destination.join(name))?.sync_all()?;
    }
    File::open(destination)?.sync_all()
}

/// Remove a directory tree, if it exists.
pub(super) fn remove_tree(path: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Only a snapshot with file references needs the new reader. Its record files
/// have the existing native cap. References share the manifest byte budget.
pub(super) fn for_publication(files: Vec<FileEntry>, linked: bool) -> Result<Manifest, String> {
    let mut list = Manifest::new(uuid::Uuid::new_v4().to_string(), files);
    if linked {
        list.version = super::attachment_index::VERSION;
    }
    validate_native(&list)?;
    if list.upload_bytes()?.len() as u64 > MANIFEST_LIMIT {
        return Err("the snapshot manifest exceeds the allowed size".into());
    }
    Ok(list)
}
