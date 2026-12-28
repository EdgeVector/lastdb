//! A snapshot's private working directory can outlive its writer after a crash.
//! Mark it before linking any runs. A later snapshot may remove only our exact
//! directory, with the marker locked and the directory identity still intact.

use crate::storage::disk_pack::admit;
use os_compat::unix::fs::MetadataExt;
use std::fs::{self, File, Metadata};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const PREFIX: &str = ".snapshot-files-";
const LEASE: &str = ".lastdb-snapshot-owner";

fn identity(id: uuid::Uuid, info: &Metadata) -> String {
    format!(
        "lastdb-snapshot-stage-v1 {id} {} {}\n",
        info.dev(),
        info.ino()
    )
}

pub(super) fn create(parent: &Path) -> io::Result<(PathBuf, File)> {
    let id = uuid::Uuid::new_v4();
    let path = parent.join(format!("{PREFIX}{id}"));
    admit::create_private_dir(&path)?;
    let mut guard = admit::open_private_write(&path.join(LEASE), true).inspect_err(|_| {
        let _ = fs::remove_dir(&path);
    })?;
    mark(&path, id, &mut guard).inspect_err(|_| {
        let _ = fs::remove_file(path.join(LEASE));
        let _ = fs::remove_dir(&path);
    })?;
    Ok((path, guard))
}

fn mark(path: &Path, id: uuid::Uuid, guard: &mut File) -> io::Result<()> {
    os_compat::try_lock(guard)?;
    guard.write_all(identity(id, &fs::symlink_metadata(path)?).as_bytes())?;
    guard.sync_all()?;
    File::open(path)?.sync_all()
}

pub(super) fn reclaim(parent: &Path) {
    // A normal database can create data/ with mode 0755. The staging
    // child and marker must still be private and owned by the same user.
    let Ok(root) = fs::symlink_metadata(parent) else {
        return;
    };
    if !root.is_dir() || root.mode() & 0o022 != 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(value) = name.to_str().and_then(|s| s.strip_prefix(PREFIX)) else {
            continue;
        };
        let Ok(id) = uuid::Uuid::parse_str(value) else {
            continue;
        };
        if id.to_string() == value {
            // Leave markerless, busy and unfamiliar directories untouched.
            let _ = remove_abandoned(&entry.path(), id, root.uid());
        }
    }
}

fn remove_abandoned(path: &Path, id: uuid::Uuid, owner: u32) -> io::Result<()> {
    if admit::private_dir_status(path)? != Some(true) {
        return Ok(());
    }
    let marker = path.join(LEASE);
    let mut guard = admit::open_nofollow_read(&marker)?;
    let info = guard.metadata()?;
    if !info.is_file() || !admit::is_private_meta(&info) || info.nlink() != 1 {
        return Ok(());
    }
    if os_compat::try_lock(&guard).is_err() {
        return Ok(());
    }
    let dir = fs::symlink_metadata(path)?;
    let expected = identity(id, &dir);
    if !dir.is_dir()
        || dir.uid() != owner
        || !admit::is_private_meta(&dir)
        || info.len() != expected.len() as u64
    {
        return Ok(());
    }
    let mut bytes = vec![0; expected.len()];
    guard.read_exact(&mut bytes)?;
    let current = fs::symlink_metadata(&marker)?;
    if bytes == expected.as_bytes() && (info.dev(), info.ino()) == (current.dev(), current.ino()) {
        fs::remove_dir_all(path)?;
    }
    Ok(())
}
