//! Cross-environment endpoint registry, home path helpers, and private-file I/O.

use base64::Engine as _;

mod dev_endpoints;
mod url_norm;

pub const IDENTITY_KEY_FILE: &str = disk_format::layout::IDENTITY_KEY_FILE;

pub fn user_hash_from_pubkey(pubkey_b64: &str) -> Result<String, String> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(pubkey_b64)
        .map_err(|e| format!("node public key is not valid base64: {e}"))?;
    let key: [u8; 32] = raw
        .try_into()
        .map_err(|_| "node public key is not 32 bytes".to_owned())?;
    Ok(portable_formats::recovery::account_id(&key))
}

fn valid_label(value: &str, max_len: usize) -> bool {
    (1..=max_len).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[must_use]
pub(crate) fn valid_label_64(value: &str) -> bool {
    valid_label(value, 64)
}

#[must_use]
pub fn valid_database_name(name: &str) -> bool {
    valid_label_64(name)
        && !name.eq_ignore_ascii_case("personal")
        && uuid::Uuid::parse_str(name).is_err()
}

pub mod private_fs {
    mod flush;

    use flush::{sync_file, sync_folder};
    pub(crate) use flush::{touch_marker, Flush};
    use os_compat::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    use std::fs::{self, OpenOptions};
    use std::io::{self, Read, Write};
    use std::path::Path;

    pub fn read_file_limited(
        path: &Path,
        limit: usize,
        require_private_mode: bool,
    ) -> io::Result<Option<Vec<u8>>> {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::ELOOP | libc::EISDIR | libc::EMLINK)
                ) =>
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "private file must be a bounded regular file",
                ));
            }
            Err(error) => return Err(error),
        };
        let opened = file.metadata()?;
        let euid = unsafe { libc::geteuid() };
        let bad_private = require_private_mode
            && (opened.uid() != euid || opened.mode() & 0o077 != 0 || opened.nlink() != 1);
        if !opened.is_file() || bad_private || opened.len() > limit as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "private file must be a bounded regular file",
            ));
        }
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "private file exceeds its size limit",
            ));
        }
        Ok(Some(bytes))
    }

    pub(crate) fn read_limited(path: &Path, limit: usize) -> io::Result<Option<Vec<u8>>> {
        read_file_limited(path, limit, true)
    }

    /// Write `bytes` to `path` with mode 0600 through a temporary file and a rename, and
    /// flush it to the medium.
    pub fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
        write_private_with(path, bytes, Flush::Full)
    }

    /// [`write_private`] that waits for the drive only as far as `flush` says.
    pub(crate) fn write_private_with(path: &Path, bytes: &[u8], flush: Flush) -> io::Result<()> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let temporary = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
        let write = (|| -> io::Result<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&temporary)?;
            os_compat::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
            file.write_all(bytes)?;
            sync_file(&file, flush)
        })();
        if let Err(error) = write {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        sync_folder(parent, flush)
    }

    /// Remove the private file `path` and flush its folder to the medium.
    pub(crate) fn remove_private(path: &Path) -> io::Result<()> {
        remove_private_with(path, Flush::Full)
    }

    /// [`remove_private`] that waits for the drive only as far as `flush` says.
    pub(crate) fn remove_private_with(path: &Path, flush: Flush) -> io::Result<()> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
                fs::remove_file(path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "private file must be a regular file",
                ));
            }
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        sync_folder(parent, flush)
    }
}

pub mod endpoints;

pub mod paths {
    use std::path::{Path, PathBuf};

    pub(crate) const LASTDB_DIR: &str = ".lastdb";
    pub(crate) const LASTDB_HOME_ENV: &str = "LASTDB_HOME";

    pub(crate) fn folddb_home() -> Result<PathBuf, String> {
        if let Ok(home) = std::env::var(LASTDB_HOME_ENV) {
            return expand_tilde_path(&home);
        }
        std::env::home_dir()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|h| h.join(LASTDB_DIR))
            .ok_or_else(|| "Cannot determine home directory".into())
    }

    pub fn expand_tilde_path(path: impl AsRef<Path>) -> Result<PathBuf, String> {
        let p = path.as_ref();
        if let Some(raw) = p.to_str().filter(|r| *r == "~" || r.starts_with("~/")) {
            let home = std::env::var("HOME").map_err(|_| {
                format!("Cannot expand ~ in path \"{raw}\": HOME environment variable not set")
            })?;
            return Ok(if let Some(rest) = raw.strip_prefix("~/") {
                PathBuf::from(home).join(rest)
            } else {
                PathBuf::from(home)
            });
        }
        Ok(p.to_path_buf())
    }
}
