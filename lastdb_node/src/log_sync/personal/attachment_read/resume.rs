//! Keep verified encrypted chunks of an interrupted open so the next open resumes.

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use super::super::snapshot_state;
use crate::profile::private_fs as disk;

const DIRECTORY: &str = "chunk-downloads";
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

pub(super) struct Resume {
    dir: PathBuf,
    complete: bool,
}

impl Resume {
    pub(super) fn new(home: &std::path::Path, database: &str, manifest: &str) -> Self {
        let root = snapshot_state::dir(home, database).join(DIRECTORY);
        expire(&root);
        Self {
            dir: root.join(manifest),
            complete: false,
        }
    }

    pub(super) fn get(&self, digest: &str, bytes: u64) -> Option<Vec<u8>> {
        let path = self.dir.join(digest);
        let held = disk::read_limited(&path, usize::try_from(bytes).ok()?)
            .ok()
            .flatten()?;
        if held.len() as u64 == bytes && super::super::files::sha256_hex(&held) == digest {
            Some(held)
        } else {
            let _ = std::fs::remove_file(path);
            None
        }
    }

    pub(super) fn keep(&self, digest: &str, sealed: &[u8]) {
        // Resumption is optional; the current read can continue if caching fails.
        let path = self.dir.join(digest);
        if !path.exists() {
            let _ = disk::write_private_with(&path, sealed, disk::Flush::None);
        }
    }

    pub(super) fn finish(&mut self) {
        self.complete = true;
    }
}

impl Drop for Resume {
    fn drop(&mut self) {
        if self.complete {
            let _ = std::fs::remove_dir_all(&self.dir);
            if let Some(root) = self.dir.parent() {
                let _ = std::fs::remove_dir(root);
            }
        }
    }
}

/// Remove abandoned partial downloads. Only this private cache is inspected.
fn expire(root: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = path.symlink_metadata() else {
            continue;
        };
        let expired = meta
            .modified()
            .ok()
            .and_then(|time| SystemTime::now().duration_since(time).ok())
            .is_some_and(|age| age > RETENTION);
        if meta.is_dir() && expired {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}
