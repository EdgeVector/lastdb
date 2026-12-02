//! The manifest of a snapshot: the native files of the frozen database, by digest.
//!
//! The files are the files of the store as they are on disk. They are already
//! encrypted at rest (AES-256-GCM, with keys derived from the node seed), so
//! the manifest lists them by path, length and SHA-256 and nothing seals them
//! again. The manifest itself holds no key and no record: it is a blob on the
//! relay, and the `snapshot` entry names it by digest and length.

use std::collections::BTreeSet;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Seek};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use fold_db::storage::disk_pack::{snapshot::DatabaseSnapshot, CAS_DIR, NODE_MARKER, RUN_DIR};
pub(super) use relay_protocol::{
    SnapshotFileEntry as FileEntry, SnapshotManifest as Manifest, MANIFEST_LIMIT,
};
use sha2::{Digest, Sha256};

/// Hash every file of the frozen database, one at a time and in chunks.
pub(super) fn inventory(cut: &DatabaseSnapshot) -> Result<Vec<FileEntry>, String> {
    let listed = cut.files().map_err(|error| error.to_string())?;
    let mut entries = Vec::with_capacity(listed.len());
    for (path, len) in listed {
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
            sha256: app_identity_crypto::hex_lower(&hash.finalize()),
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    validate_files(&entries)?;
    Ok(entries)
}

/// Check the manifest structure (version, counts, digests) and native store completeness.
pub(super) fn validate_native(manifest: &Manifest) -> Result<(), String> {
    manifest.validate_structure()?;
    validate_native_paths(&manifest.files)
}

/// Refuse a file list that is not structurally valid or not exactly the native files of a store.
fn validate_files(files: &[FileEntry]) -> Result<(), String> {
    relay_protocol::validate_entries_structure(files)?;
    validate_native_paths(files)
}

/// Refuse a file list that is not exactly the native files of a store.
fn validate_native_paths(files: &[FileEntry]) -> Result<(), String> {
    let mut paths = BTreeSet::new();
    for entry in files {
        if !native_path(&entry.path) || !paths.insert(entry.path.as_str()) {
            return Err("a snapshot lists an unexpected or repeated file".into());
        }
    }
    let complete = paths.contains(NODE_MARKER)
        && [RUN_DIR, CAS_DIR].iter().all(|root| {
            ["CURRENT", "laststore-run-home-v2"]
                .iter()
                .all(|file| paths.contains(format!("{root}/{file}").as_str()))
        });
    if complete {
        Ok(())
    } else {
        Err("a snapshot lacks native database metadata".into())
    }
}

/// True for the node marker, the two manifests of a store and its run files.
fn native_path(path: &str) -> bool {
    if path == NODE_MARKER {
        return true;
    }
    let Some((root, name)) = path.split_once('/') else {
        return false;
    };
    if root != RUN_DIR && root != CAS_DIR {
        return false;
    }
    matches!(name, "CURRENT" | "laststore-run-home-v2")
        || name
            .strip_prefix("runs/")
            .and_then(|run| run.strip_suffix(".ldrun"))
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id))
}

/// Reserve a fresh destination for this restore. The folder of the database holds it, and a
/// fresh home has no such folder yet.
pub(super) fn reserve_destination(destination: &Path) -> std::io::Result<()> {
    if let Some(folder) = destination.parent() {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(folder)?;
    }
    DirBuilder::new().mode(0o700).create(destination)
}

/// Make the store layout inside the reserved directory.
pub(super) fn create_layout(destination: &Path) -> std::io::Result<()> {
    for name in [RUN_DIR, CAS_DIR] {
        let home = destination.join(name);
        DirBuilder::new().mode(0o700).create(&home)?;
        DirBuilder::new().mode(0o700).create(home.join("runs"))?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(home.join("LOCK"))?
            .sync_all()?;
    }
    Ok(())
}

/// Make the installed layout durable.
pub(super) fn sync_layout(destination: &Path) -> std::io::Result<()> {
    for name in [RUN_DIR, CAS_DIR] {
        File::open(destination.join(name).join("runs"))?.sync_all()?;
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
