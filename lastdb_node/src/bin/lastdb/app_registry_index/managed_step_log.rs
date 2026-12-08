//! Keep the core-owned capture file regular and refuse aliases before redirecting a child.

use std::fs::{File, OpenOptions};
use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::Path;

fn open(path: &Path, append: bool) -> Result<File, String> {
    let mut opts = OpenOptions::new();
    opts.read(!append).append(append).create(append);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600);
    }
    let file = opts.open(path).map_err(|error| {
        format!(
            "could not open managed step log {}: {error}",
            path.display()
        )
    })?;
    let meta = file.metadata().map_err(|error| error.to_string())?;
    if !meta.is_file() {
        return Err("managed step log must be a regular file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.nlink() != 1 {
            return Err("managed step log must not have hard-link aliases".into());
        }
    }
    Ok(file)
}

pub(super) fn append(path: &Path) -> Result<File, String> {
    open(path, true)
}

pub(super) fn prepare_append(path: &Path, max_bytes: u64) -> Result<(), String> {
    let file = open(path, true)?;
    if file.metadata().map_err(|error| error.to_string())?.len() > max_bytes {
        file.set_len(0).map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub(super) fn read_tail(path: &Path, max_bytes: u64) -> Result<Vec<u8>, String> {
    let mut file = open(path, false)?;
    let size = file.metadata().map_err(|error| error.to_string())?.len();
    file.seek(SeekFrom::Start(size.saturating_sub(max_bytes)))
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    file.take(max_bytes)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    Ok(bytes)
}
