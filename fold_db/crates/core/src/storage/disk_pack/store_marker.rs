//! The marker files of a store: the `layout` marker (the snapshot layout of the store files)
//! and the local `home-format` file, and the refusal of a retired home.

use super::run_node::{bad_admission, open_nofollow_read};
use super::{StorageError, StorageResult};
use crate::storage::format::{
    HOME_FORMAT_BYTES, HOME_FORMAT_FILE, LAYOUT_FILE, RECORD_PROFILE, RETIRED_NODE_MARKER,
    RETIRED_SHARED_DIR,
};
use std::fs;
use std::io::Read;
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
    marker.take(129).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// The home format of a store this build opens: `home-format` holds this build's number.
/// The file is local to the home; a snapshot never holds it.
pub(super) fn require_home_format(root: &Path) -> StorageResult<()> {
    refuse_retired_home(root)?;
    let bytes = read_marker(&root.join(HOME_FORMAT_FILE), "home format file")?;
    (bytes.as_slice() == HOME_FORMAT_BYTES)
        .then_some(())
        .ok_or_else(|| {
            bad_admission(
                "the store is of another home format; a release with a new home format is never an upgrade: copy the home once into a new home with `lastdb home` of this build",
            )
        })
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
