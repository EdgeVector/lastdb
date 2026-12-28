//! Sealed files of spool entries: one file per entry that names a file, in one folder beside
//! the main home. A file is written before the commit of its entry, as an ordered write, so the
//! commit cannot reach the drive before it.

use super::Error;
use crate::storage::disk_pack::admit;
use os_compat::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

pub(super) fn path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!("{sequence:020}.bin"))
}

pub(super) fn extra_path(dir: &Path, sequence: u64, index: u32) -> PathBuf {
    super::super::extra_file_path(dir, sequence, index)
}

/// Create the folder if it is missing. A folder that is not private is refused.
pub(super) fn ensure_dir(dir: &Path) -> Result<(), Error> {
    if dir.symlink_metadata().is_err() {
        admit::create_private_dir(dir).map_err(|_| Error::Unavailable)?;
        let parent = dir.parent().ok_or(Error::Unavailable)?;
        std::fs::File::open(parent)
            .and_then(|folder| folder.sync_all())
            .map_err(|_| Error::Unavailable)?;
    }
    match admit::private_dir_status(dir) {
        Ok(Some(true)) => Ok(()),
        _ => Err(Error::Unavailable),
    }
}

/// Write the sealed file of entry `sequence`. A file left by a commit that failed is replaced.
pub(super) fn write(dir: &Path, sequence: u64, bytes: &[u8]) -> Result<PathBuf, Error> {
    let target = path(dir, sequence);
    remove(&target)?;
    laststore::write_new_file_ordered(&target, bytes).map_err(|_| Error::Unavailable)?;
    Ok(target)
}

/// Write sealed extra transfer blob `index` for entry `sequence`.
pub(super) fn write_extra(
    dir: &Path,
    sequence: u64,
    index: u32,
    bytes: &[u8],
) -> Result<PathBuf, Error> {
    let target = extra_path(dir, sequence, index);
    remove(&target)?;
    laststore::write_new_file_ordered(&target, bytes).map_err(|_| Error::Unavailable)?;
    Ok(target)
}

/// Put the sealed file of entry `sequence`, held at `from` with `bytes` bytes, in the folder.
pub(super) fn copy(dir: &Path, sequence: u64, from: &Path, bytes: u64) -> Result<PathBuf, Error> {
    let held = std::fs::read(from).map_err(|_| Error::Unavailable)?;
    if held.len() as u64 != bytes {
        return Err(Error::Gap);
    }
    write(dir, sequence, &held)
}

/// Copy sealed extra transfer blob `index` for entry `sequence`.
pub(super) fn copy_extra(
    dir: &Path,
    sequence: u64,
    index: u32,
    from: &Path,
    bytes: u64,
) -> Result<PathBuf, Error> {
    let held = std::fs::read(from).map_err(|_| Error::Unavailable)?;
    if held.len() as u64 != bytes {
        return Err(Error::Gap);
    }
    write_extra(dir, sequence, index, &held)
}

/// Paths of sealed extra transfer blobs for `sequence`, in index order.
pub(super) fn extra_paths(dir: &Path, sequence: u64) -> Result<Vec<PathBuf>, Error> {
    let mut out = Vec::new();
    for index in 0u32.. {
        let path = extra_path(dir, sequence, index);
        match std::fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => return Err(Error::Unavailable),
            Ok(_) => out.push(path),
        }
    }
    Ok(out)
}

pub(super) fn remove(target: &Path) -> Result<(), Error> {
    match std::fs::remove_file(target) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(Error::Unavailable),
    }
}

/// The sealed file of an entry, checked against the length its entry records.
pub(super) fn check(target: &Path, bytes: u64) -> Result<(), Error> {
    let held = match std::fs::symlink_metadata(target) {
        Ok(held) => held,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(Error::Gap),
        Err(_) => return Err(Error::Unavailable),
    };
    if !held.is_file() || !admit::is_private_meta(&held) || held.nlink() != 1 || held.len() != bytes
    {
        return Err(Error::Gap);
    }
    Ok(())
}

/// Remove every file whose entry is not in the spool: at or below `acked`, or above `head`.
/// A crash between a commit and the removal of its files leaves such files.
pub(super) fn sweep(dir: &Path, acked: u64, head: u64) -> Result<(), Error> {
    let listing = std::fs::read_dir(dir).map_err(|_| Error::Unavailable)?;
    for item in listing {
        let item = item.map_err(|_| Error::Unavailable)?;
        let name = item.file_name();
        let Some(name) = name.to_str() else {
            return Err(Error::Gap);
        };
        let sequence = parse_spool_name(name);
        match sequence {
            Some(sequence) if sequence > acked && sequence <= head => {}
            Some(_) => remove(&item.path())?,
            // An ordered write leaves no partial name, so anything else is not the spool's.
            None => return Err(Error::Gap),
        }
    }
    Ok(())
}

/// List sealed extra transfer blobs for `sequence`, in index order.
pub(super) fn list_extras(
    dir: &Path,
    sequence: u64,
) -> Result<Vec<super::super::EntryFile>, Error> {
    use lastdb_model::hex::sha256_hex;
    let mut out = Vec::new();
    for index in 0u32.. {
        let path = extra_path(dir, sequence, index);
        match std::fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => return Err(Error::Unavailable),
            Ok(held) => {
                if !held.is_file() || !admit::is_private_meta(&held) || held.nlink() != 1 {
                    return Err(Error::Gap);
                }
                let bytes = std::fs::read(&path).map_err(|_| Error::Unavailable)?;
                if bytes.len() as u64 != held.len() {
                    return Err(Error::Gap);
                }
                out.push(super::super::EntryFile {
                    path,
                    sha256: sha256_hex(&bytes),
                    bytes: held.len(),
                });
            }
        }
    }
    Ok(out)
}

fn parse_spool_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".bin")?;
    if let Some((digits, rest)) = stem.split_once(".c") {
        if rest.len() == 4 && rest.bytes().all(|b| b.is_ascii_digit()) {
            return parse_seq(digits);
        }
        return None;
    }
    parse_seq(stem)
}

fn parse_seq(digits: &str) -> Option<u64> {
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}
