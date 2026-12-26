//! The folder an app grant may receive a held file into.
//!
//! The launcher names it when it registers the app. A grant without one
//! writes nothing. The path is part of the grant and is stored with it.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use super::reply::HostError;

const MAX_DATA_LEN: usize = 4096;

/// The canonical data folder for `app`, or why `data` cannot be used.
pub(in crate::exec) fn accept(home: &Path, app: &str, data: &str) -> Result<PathBuf, HostError> {
    let path = Path::new(data);
    if data.is_empty() || data.len() > MAX_DATA_LEN || !path.is_absolute() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the app data folder must be an absolute path",
        ));
    }
    if !real_dir(path) {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the app data folder must be a directory and not a symlink",
        ));
    }
    let canonical = fs::canonicalize(path).map_err(|_| {
        HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the app data folder must be a directory and not a symlink",
        )
    })?;
    if !is_app_data(&canonical, app) {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the app data folder must be that app's data directory",
        ));
    }
    outside_home(&canonical, home)?;
    Ok(canonical)
}

/// Create the app's persistent data and temporary directories for one database.
pub(super) fn bound_dir(base: &Path, home: &Path, database: &str) -> Result<PathBuf, HostError> {
    if !valid_hash(database) {
        return Err(HostError::internal("database id is not 64 hex digits"));
    }
    let base = checked_data(base, home)?;
    let scopes = private_child(&base, "databases")?;
    let data = private_child(&scopes, database)?;
    private_child(&data, "tmp")?;
    Ok(data)
}

fn private_child(parent: &Path, name: &str) -> Result<PathBuf, HostError> {
    let child = parent.join(name);
    match fs::DirBuilder::new().mode(0o700).create(&child) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(HostError::internal(format!(
                "could not create app data directory: {error}"
            )))
        }
    }
    if real_dir(&child) && fs::canonicalize(&child).is_ok_and(|real| real == child) {
        Ok(child)
    } else {
        Err(HostError::internal(
            "app data directory is not a real directory",
        ))
    }
}

/// The export path when a regular file matching `hash` and `size` is already there. Creates nothing.
pub(in crate::exec) fn existing_export(
    data: &Path,
    home: &Path,
    hash: &str,
    size: u64,
) -> Option<PathBuf> {
    let data = checked_data(data, home).ok()?;
    let dest = export_path(&data, hash).ok()?;
    let files = dest.parent()?;
    if !real_dir(files) {
        return None;
    }
    regular_file_matches(&dest, hash, size).then_some(dest)
}

/// Contents to publish as an exported record file.
pub(in crate::exec) enum ExportContent<'a> {
    Bytes(&'a [u8]),
    Stream(fs::File, u64),
}

impl ExportContent<'_> {
    fn len(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::Stream(_, len) => *len,
        }
    }

    fn write_to(&mut self, file: &mut fs::File) -> io::Result<()> {
        match self {
            Self::Bytes(bytes) => file.write_all(bytes),
            Self::Stream(source, len) => {
                use io::Read as _;
                let copied = io::copy(&mut source.take(len.saturating_add(1)), file)?;
                if copied != *len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "the exported file length changed",
                    ));
                }
                Ok(())
            }
        }
    }
}

/// Write `bytes` to `<data>/files/<hash>`. A regular file with matching digest is reused.
pub(in crate::exec) fn write_export(
    data: &Path,
    home: &Path,
    hash: &str,
    bytes: ExportContent<'_>,
) -> Result<PathBuf, HostError> {
    let data = checked_data(data, home)?;
    let dest = export_path(&data, hash)?;
    let files = ensure_files(&data)?;
    if dest.parent() != Some(files.as_path()) {
        return Err(HostError::internal("file export left the app data folder"));
    }
    if regular_file_matches(&dest, hash, bytes.len()) {
        return Ok(dest);
    }
    write_new(&files, &dest, hash, bytes)
}

/// The path when a regular file matching `hash` and `size` is already named `hash` in `dir`.
pub(in crate::exec) fn existing_named(dir: &Path, hash: &str, size: u64) -> Option<PathBuf> {
    let dest = named_path(dir, hash).ok()?;
    if !real_dir(dir) {
        return None;
    }
    regular_file_matches(&dest, hash, size).then_some(dest)
}

/// Write `bytes` to `<dir>/<hash>`. A regular file with matching digest is reused.
/// `dir` must already exist. This does not create it.
pub(in crate::exec) fn write_named(
    dir: &Path,
    hash: &str,
    bytes: ExportContent<'_>,
) -> Result<PathBuf, HostError> {
    if !real_dir(dir) {
        return Err(HostError::internal(
            "file_dir must be a directory and not a symlink",
        ));
    }
    let dest = named_path(dir, hash)?;
    if regular_file_matches(&dest, hash, bytes.len()) {
        return Ok(dest);
    }
    write_new(dir, &dest, hash, bytes)
}

fn named_path(dir: &Path, hash: &str) -> Result<PathBuf, HostError> {
    if !valid_hash(hash) {
        return Err(HostError::internal("record file hash is not 64 hex digits"));
    }
    let dest = dir.join(hash);
    if dest.parent() != Some(dir) {
        return Err(HostError::internal("file export left the named folder"));
    }
    Ok(dest)
}

fn real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
}

fn is_app_data(path: &Path, app: &str) -> bool {
    path.file_name().and_then(|name| name.to_str()) == Some("data")
        && path
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
            == Some(app)
        && crate::profile::valid_label_64(app)
}

fn outside_home(data: &Path, home: &Path) -> Result<(), HostError> {
    let home = fs::canonicalize(home)
        .map_err(|_| HostError::internal("the LastDB home is not a directory"))?;
    if data == home || data.starts_with(&home) {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the app data folder must stay outside the LastDB home",
        ));
    }
    Ok(())
}

fn checked_data(data: &Path, home: &Path) -> Result<PathBuf, HostError> {
    if !real_dir(data) {
        return Err(HostError::internal(
            "the app data folder must be a directory and not a symlink",
        ));
    }
    let canonical = fs::canonicalize(data).map_err(|_| {
        HostError::internal("the app data folder must be a directory and not a symlink")
    })?;
    if canonical != data {
        return Err(HostError::internal(
            "the app data folder must be a directory and not a symlink",
        ));
    }
    outside_home(&canonical, home).map_err(|error| match error.code {
        lastdb_api::ErrorCode::InvalidRequest => HostError::internal(error.message),
        _ => error,
    })?;
    Ok(canonical)
}

fn export_path(data: &Path, hash: &str) -> Result<PathBuf, HostError> {
    if !valid_hash(hash) {
        return Err(HostError::internal("record file hash is not 64 hex digits"));
    }
    let dest = data.join("files").join(hash);
    let rest = Path::new("files").join(hash);
    if dest.strip_prefix(data).ok() != Some(rest.as_path()) {
        return Err(HostError::internal("file export left the app data folder"));
    }
    Ok(dest)
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn ensure_files(data: &Path) -> Result<PathBuf, HostError> {
    let files = data.join("files");
    match fs::symlink_metadata(&files) {
        Ok(meta) if meta.is_dir() && !meta.file_type().is_symlink() => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(&files).map_err(|error| {
                HostError::internal(format!(
                    "could not create the app files folder: {}",
                    error.kind()
                ))
            })?;
        }
        _ => {
            return Err(HostError::internal(
                "the app files folder must be a directory and not a symlink",
            ));
        }
    }
    if !real_dir(&files) {
        return Err(HostError::internal(
            "the app files folder must be a directory and not a symlink",
        ));
    }
    open_dir(&files)?
        .set_permissions(fs::Permissions::from_mode(0o700))
        .map_err(|error| {
            HostError::internal(format!(
                "could not protect the app files folder: {}",
                error.kind()
            ))
        })?;
    if !real_dir(&files) {
        return Err(HostError::internal(
            "the app files folder must be a directory and not a symlink",
        ));
    }
    Ok(files)
}

fn write_new(
    files: &Path,
    dest: &Path,
    hash: &str,
    mut bytes: ExportContent<'_>,
) -> Result<PathBuf, HostError> {
    let temporary = files.join(format!(".{hash}.{}.tmp", uuid::Uuid::new_v4()));
    if temporary.parent() != Some(files) {
        return Err(HostError::internal("file export left the app data folder"));
    }
    let write = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&temporary)?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        bytes.write_to(&mut file)?;
        file.sync_all()
    })();
    if let Err(error) = write {
        let _ = fs::remove_file(&temporary);
        return Err(HostError::internal(format!(
            "could not write the record file: {}",
            error.kind()
        )));
    }
    if regular_file_matches(dest, hash, bytes.len()) {
        let _ = fs::remove_file(&temporary);
        return Ok(dest.to_path_buf());
    }
    if let Err(error) = fs::rename(&temporary, dest) {
        let _ = fs::remove_file(&temporary);
        return Err(HostError::internal(format!(
            "could not place the record file: {}",
            error.kind()
        )));
    }
    if !regular_file_matches(dest, hash, bytes.len()) {
        let _ = fs::remove_file(dest);
        return Err(HostError::internal(
            "the record file failed verification after it was placed",
        ));
    }
    sync_dir(files)?;
    Ok(dest.to_path_buf())
}

fn regular_file_matches(path: &Path, expected_hash: &str, expected_size: u64) -> bool {
    use io::Read as _;
    use sha2::{Digest as _, Sha256};
    let Ok(mut file) = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    else {
        return false;
    };
    let Ok(meta) = file.metadata() else {
        return false;
    };
    if !meta.is_file() || meta.len() != expected_size {
        return false;
    }
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return false,
        };
        total = total.saturating_add(n as u64);
        if total > expected_size {
            return false;
        }
        hasher.update(&buf[..n]);
    }
    total == expected_size && app_identity_crypto::hex_lower(&hasher.finalize()) == expected_hash
}

fn open_dir(path: &Path) -> Result<fs::File, HostError> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| {
            HostError::internal(format!(
                "could not open the folder the file is written in: {}",
                error.kind()
            ))
        })
}

fn sync_dir(path: &Path) -> Result<(), HostError> {
    open_dir(path)?.sync_all().map_err(|error| {
        HostError::internal(format!(
            "could not finish the record file: {}",
            error.kind()
        ))
    })
}
