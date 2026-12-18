//! The marker files of a store: the `layout` marker (the snapshot layout of the store files)
//! and the local `home-format` file (the home marker: a writer format and a minimum reader
//! format, `disk_format::versions::HomeMarker`), and the refusal of a retired home.

use super::run_node::{bad_admission, open_nofollow_read};
use super::{StorageError, StorageResult};
use crate::storage::format::{
    HOME_FORMAT, HOME_FORMAT_FILE, HOME_MIN_READER, LAYOUT_FILE, RECORD_PROFILE,
    RETIRED_NODE_MARKER, RETIRED_SHARED_DIR, STAGED_HOME_FORMAT_FILE,
};
use disk_format::versions::{read_home_marker, HOME_MARKER_MAX_BYTES};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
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

/// Admit the home marker of a store this build opens, and raise it to this build.
///
/// The marker states a writer format and a minimum reader format. This build opens the home
/// when its own [`HOME_FORMAT`] is at least the minimum reader format; an older build that is
/// still a reader of the home (a rollback) opens it too. On open the marker is raised to
/// `writer = max(writer, HOME_FORMAT)` and `min_reader = max(min_reader, HOME_MIN_READER)`
/// with a staged write and a rename; nothing lowers either number. The file is local to the
/// home; a snapshot never holds it.
pub(super) fn require_home_format(root: &Path) -> StorageResult<()> {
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
    let raised = marker.after_open();
    if raised != marker {
        let staged = root.join(STAGED_HOME_FORMAT_FILE);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&staged)?;
        file.write_all(&raised.to_bytes())?;
        file.sync_all()?;
        fs::rename(&staged, root.join(HOME_FORMAT_FILE))?;
        File::open(root)?.sync_all()?;
    }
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
