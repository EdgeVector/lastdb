//! The marker files of a store: the `layout` marker (the snapshot layout of the store files)
//! and the local `home-format` file (the home marker: a writer format and a minimum reader
//! format, `disk_format::versions::HomeMarker`), and the refusal of a retired home.

use super::run_node::{bad_admission, open_nofollow_read, open_private_write};
use super::{StorageError, StorageResult};
use crate::storage::format::{
    HOME_FORMAT, HOME_FORMAT_FILE, HOME_MIN_READER, LAYOUT_FILE, RECORD_PROFILE,
    RETIRED_NODE_MARKER, RETIRED_SHARED_DIR, STAGED_HOME_FORMAT_FILE,
};
use disk_format::versions::{
    read_home_marker, HomeMarker, DEFERRED_FILE_MIN_READER, HOME_MARKER_MAX_BYTES,
};
use os_compat::unix::fs::MetadataExt;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::path::Path;

fn refuse_retired_home(root: &Path) -> StorageResult<()> {
    if fs::symlink_metadata(root.join(RETIRED_SHARED_DIR)).is_ok_and(|meta| meta.is_dir()) {
        return Err(StorageError::RetiredFormat(
            "the dedicated shared home format is retired",
        ));
    }
    if fs::symlink_metadata(root.join(RETIRED_NODE_MARKER)).is_ok() {
        return Err(StorageError::RetiredFormat(
            "this store is of an older home format; copy the home once into a new home with `lastdb home` of this build",
        ));
    }
    Ok(())
}

/// Read a small marker file that must be a regular file.
fn read_marker(path: &Path, what: &str) -> StorageResult<Vec<u8>> {
    let marker = open_nofollow_read(path)?;
    if !marker.metadata()?.is_file() {
        return Err(bad_admission(&format!("the {what} is not a regular file")));
    }
    let mut bytes = Vec::new();
    marker
        .take(HOME_MARKER_MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn admitted_marker(root: &Path) -> StorageResult<(HomeMarker, Vec<u8>)> {
    refuse_retired_home(root)?;
    let bytes = read_marker(&root.join(HOME_FORMAT_FILE), "home format file")?;
    let Some(marker) = read_home_marker(&bytes) else {
        return Err(bad_admission(
            "the home marker is not `writer=<n>` and `min_reader=<n>`: the store is of an older home format or damaged; copy the home once into a new home with `lastdb home` of this build",
        ));
    };
    if !marker.opened_by(HOME_FORMAT) {
        return Err(bad_admission(&format!(
            "the home needs home format {} or newer and this LastDB is home format {HOME_FORMAT}; install a newer LastDB",
            marker.min_reader
        )));
    }
    // No build reads two home formats. A home whose writer is below this build's minimum
    // reader still holds the older shape; refuse before raising the marker so a failed
    // open never leaves a home the previous build cannot open.
    if marker.writer < HOME_MIN_READER {
        return Err(bad_admission(&format!(
            "this home is home format {} and this LastDB stores home format {HOME_MIN_READER} or newer; \
             copy it once into a new home with `lastdb home` of this build: \
             https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md",
            marker.writer
        )));
    }
    Ok((marker, bytes))
}

/// Ordinary homes retain their existing minimum reader. A newly created
/// store already has this build's marker and holds the creation lock.
pub(super) fn require_home_format(root: &Path) -> StorageResult<()> {
    let (marker, _) = admitted_marker(root)?;
    if marker != marker.after_open() {
        raise_marker(root, HOME_MIN_READER)?;
    }
    Ok(())
}

/// Require a reader that accounts for remote-only attachments. The caller
/// owns the open database or its private staging directory and must wait for
/// success before applying a deferred write or installing a lazy restore.
pub fn require_deferred_file_reader(data: &Path) -> StorageResult<()> {
    raise_marker(data, DEFERRED_FILE_MIN_READER)
}

/// Prevent an older writer from treating a missing attachment as live.
pub fn require_missing_file_reader(data: &Path) -> StorageResult<()> {
    raise_marker(data, disk_format::versions::MISSING_FILE_MIN_READER)
}

/// A repaired file can use a different upload from the edit that owns it.
/// Older readers would use the wrong upload when opening that file.
pub fn require_repaired_file_reader(data: &Path) -> StorageResult<()> {
    raise_marker(data, disk_format::versions::REPAIRED_FILE_MIN_READER)
}

/// A chunked record file stores ordered CAS rows the older single-blob
/// reader would miss. Raise the floor before the first chunked write.
pub fn require_chunked_file_reader(data: &Path) -> StorageResult<()> {
    raise_marker(data, disk_format::versions::CHUNKED_FILE_MIN_READER)
}

fn raise_marker(root: &Path, floor: u32) -> StorageResult<()> {
    // Serialize with creation and every other marker raise. Reread under
    // the lock so a concurrent ordinary open cannot lower a lazy floor.
    let folder = open_nofollow_read(root)?;
    let directory = folder.metadata()?;
    if !directory.is_dir() {
        return Err(bad_admission("the database directory is invalid"));
    }
    os_compat::try_lock(&folder).map_err(|error| {
        bad_admission(&format!("cannot lock the home marker for update: {error}"))
    })?;
    let (marker, bytes) = admitted_marker(root)?;
    read_stopped_node_profile(root)?;
    let mut raised = marker.after_open();
    raised.min_reader = raised.min_reader.max(floor);
    if raised != marker {
        let mut next = raised.to_bytes();
        // The marker grammar requires canonical decimal lines. Preserve
        // every optional line supplied by a newer compatible writer.
        next.extend_from_slice(&bytes[marker.to_bytes().len()..]);
        if next.len() > HOME_MARKER_MAX_BYTES {
            return Err(bad_admission("the home marker exceeds its size limit"));
        }
        let staged = root.join(STAGED_HOME_FORMAT_FILE);
        match fs::symlink_metadata(&staged) {
            Ok(meta) if meta.is_file() && meta.nlink() == 1 && meta.uid() == directory.uid() => {
                fs::remove_file(&staged)?;
            }
            Ok(_) => return Err(bad_admission("unsafe staged home marker")),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = open_private_write(&staged, true)?;
        file.write_all(&next)?;
        file.sync_all()?;
        fs::rename(&staged, root.join(HOME_FORMAT_FILE))?;
    }
    // Also finish the fence on retry after a successful rename whose
    // directory sync failed. No deferred record can precede this flush.
    folder.sync_all()?;
    Ok(())
}

/// The snapshot layout of the store files: the `layout` marker. Another layout number needs
/// another LastDB and is not damage; bytes that are not the marker form are damage.
pub(super) fn read_stopped_node_profile(root: &Path) -> StorageResult<u16> {
    refuse_retired_home(root)?;
    let bytes = read_marker(&root.join(LAYOUT_FILE), "layout marker")?;
    match disk_format::snapshot::read_layout(&bytes) {
        disk_format::snapshot::Layout::Known => Ok(RECORD_PROFILE),
        disk_format::snapshot::Layout::Other(number) => Err(bad_admission(&format!(
            "the store files are of snapshot layout {number}; this store needs a newer LastDB"
        ))),
        disk_format::snapshot::Layout::Damaged => {
            Err(bad_admission("the layout marker is damaged"))
        }
    }
}
