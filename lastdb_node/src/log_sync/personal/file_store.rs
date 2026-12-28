//! Immutable, already sealed attachment bytes. The name identifies the file
//! version. Its independently authenticated digest identifies the exact bytes.

use crate::offline_home::{self as disk, DIR_FLAGS};
use mutation_log::Hex32;
use os_compat::unix::fs::MetadataExt;
use rustix::fs::{self, AtFlags, Mode, OFlags, RenameFlags};
use rustix::io::Errno;
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const DIRECTORY: &str = "file-blobs";
const INVALID: &str = "invalid sealed attachment reference";
const MISMATCH: &str = "sealed attachment differs from its signed reference";
const DISK: &str = "cannot access the private attachment store";
const UNSAFE: &str = "attachment is not a private regular file";
const CHANGED: &str = "attachment location changed during access";

pub(super) fn keep(root: &Path, name: &str, digest: &str, bytes: &[u8]) -> Result<PathBuf, String> {
    let expected = Expected::new(name, digest, bytes.len() as u64)?;
    expected.install(root, bytes)
}

/// The spool requires a single link per file, even after a crash. Copy its
/// bytes unchanged through a bounded buffer and never change its inode.
pub(super) fn stage(
    root: &Path,
    name: &str,
    src: &Path,
    digest: &str,
    len: u64,
) -> Result<PathBuf, String> {
    let expected = Expected::new(name, digest, len)?;
    let parent = directory(src.parent().ok_or(DISK)?)?;
    let source = open(&parent, src.file_name().ok_or(DISK)?, len)?.ok_or(DISK)?;
    expected.install(root, source)
}

pub(super) fn find(
    root: &Path,
    name: &str,
    digest: &str,
    len: u64,
) -> Result<Option<PathBuf>, String> {
    let expected = Expected::new(name, digest, len)?;
    let Some(dir) = store(root, false)? else {
        return Ok(None);
    };
    expected.existing(root, &dir)
}

/// Probe only the names from verified history. An empty store is common
/// for linked files, and needs no scan of the database's current records.
pub(super) fn present<'a>(
    root: &Path,
    names: impl Iterator<Item = &'a str>,
) -> Result<std::collections::BTreeSet<String>, String> {
    let mut found = std::collections::BTreeSet::new();
    let Some(dir) = store(root, false)? else {
        return Ok(found);
    };
    os_compat::try_lock(&dir).map_err(|_| DISK)?;
    for name in names {
        Hex32::from_hex(name).map_err(|_| INVALID)?;
        if disk::entry_present(&dir, name)? {
            found.insert(name.to_owned());
        }
    }
    Ok(found)
}

/// A page of names is only a lookup hint. No file is opened for removal
/// without separately authenticating the upload and rechecking the inode.
pub(super) struct Scan {
    dir: disk::DirInode,
    entries: std::fs::ReadDir,
}

impl Scan {
    pub(super) fn page(
        root: &Path,
        previous: Option<Self>,
    ) -> Result<(Vec<String>, Option<Self>), String> {
        let Some(dir) = store(root, false)? else {
            return Ok((Vec::new(), None));
        };
        os_compat::try_lock(&dir).map_err(|_| DISK)?;
        let identity = disk::DirInode::of_file(&dir).map_err(|_| DISK)?;
        let path = root.join(DIRECTORY);
        let mut scan = match previous {
            Some(scan) if scan.dir == identity => scan,
            Some(_) => return Err(CHANGED.into()),
            None => Self {
                dir: identity,
                entries: std::fs::read_dir(&path).map_err(|_| DISK)?,
            },
        };
        let mut names = Vec::new();
        let mut more = true;
        for _ in 0..256 {
            let Some(entry) = scan.entries.next() else {
                more = false;
                break;
            };
            let name = entry.map_err(|_| DISK)?.file_name();
            if let Some(name) = name.to_str().filter(|s| relay_protocol::is_hex64(s)) {
                names.push(name.to_owned());
            }
        }
        if !identity.matches_dir(&path) || !disk::same_inode(&directory(root)?, DIRECTORY, &dir) {
            return Err(CHANGED.into());
        }
        Ok((names, more.then_some(scan)))
    }
}

/// Remove only an exact immutable attachment, never the linked file, spool,
/// a replacement inode or even the writer's temporary file. Return false
/// when no such private copy was present.
pub(super) fn retire(
    root: &Path,
    name: &str,
    digest: &str,
    len: u64,
    idle: impl FnOnce() -> bool,
) -> Result<bool, String> {
    let expected = Expected::new(name, digest, len)?;
    let Some(dir) = store(root, false)? else {
        return Ok(false);
    };
    os_compat::try_lock(&dir).map_err(|_| DISK)?;
    let Some(file) = open(&dir, OsStr::new(name), len)? else {
        return Ok(false);
    };
    os_compat::try_lock(&file).map_err(|_| DISK)?;
    expected.verify(&file, io::sink())?;
    if !idle() || file.metadata().map_err(|_| DISK)?.mode() & 0o7777 != 0o600 {
        return Err(CHANGED.into());
    }
    disk::require_mode_0700_directory(&dir, DISK)?;
    expected.checked_path(root, &dir, &file)?;
    fs::unlinkat(&dir, name, AtFlags::empty()).map_err(|_| DISK)?;
    dir.sync_all().map_err(|_| DISK)?;
    Ok(true)
}

fn directory(path: &Path) -> Result<File, String> {
    let path = std::path::absolute(path).map_err(|_| DISK)?;
    let dir = disk::open_directory(&path).map_err(|_| DISK)?;
    disk::require_owned_directory(&dir).map_err(|_| DISK)?;
    Ok(dir)
}

fn store(root: &Path, create: bool) -> Result<Option<File>, String> {
    let parent = directory(root)?;
    if create {
        match fs::mkdirat(&parent, DIRECTORY, Mode::from_bits_truncate(0o700)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(_) => return Err(DISK.into()),
        }
        // Also cover a concurrent creator that has not synced the parent yet.
        parent.sync_all().map_err(|_| DISK)?;
    }
    let dir = match fs::openat(&parent, DIRECTORY, DIR_FLAGS, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) if !create => return Ok(None),
        Err(_) => return Err(DISK.into()),
    };
    disk::require_mode_0700_directory(&dir, DISK)?;
    Ok(Some(dir))
}

fn open_private(dir: &File, name: &OsStr) -> Result<Option<File>, String> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match fs::openat(dir, name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(_) => return Err(DISK.into()),
    };
    let meta = file.metadata().map_err(|_| DISK)?;
    if !disk::is_private_file(&meta) {
        return Err(UNSAFE.into());
    }
    Ok(Some(file))
}

fn open(dir: &File, name: &OsStr, len: u64) -> Result<Option<File>, String> {
    let Some(file) = open_private(dir, name)? else {
        return Ok(None);
    };
    if file.metadata().map_err(|_| DISK)?.len() != len {
        return Err(MISMATCH.into());
    }
    Ok(Some(file))
}

fn partial_name(dir: &File) -> Result<String, String> {
    let inode = dir.metadata().map_err(|_| DISK)?.ino();
    Ok(format!(".lastdb-attachment-v1-{inode:016x}.tmp"))
}

/// Reserve exactly one temporary name per attachment directory. A writer
/// takes the directory lock before looking for a leftover or creating a file,
/// and holds it through publication. A crash releases both kernel locks.
/// No directory scan, persistent lock file or age heuristic is needed.
fn claim(root: &Path, dir: &File) -> Result<String, String> {
    os_compat::lock(dir).map_err(|_| DISK)?;
    disk::require_mode_0700_directory(dir, DISK)?;
    if !disk::same_inode(&directory(root)?, DIRECTORY, dir) {
        return Err(CHANGED.into());
    }
    let temp = partial_name(dir)?;
    if let Some(file) = open_private(dir, OsStr::new(&temp))? {
        os_compat::try_lock(&file).map_err(|_| DISK)?;
        discard(root, dir, &file)?;
        dir.sync_all().map_err(|_| DISK)?;
    }
    Ok(temp)
}

/// Only the reserved partial file can be discarded. Recheck both directory
/// and file identities under the locks, including for a failed write.
fn discard(root: &Path, dir: &File, file: &File) -> Result<(), String> {
    let temp = partial_name(dir)?;
    let meta = file.metadata().map_err(|_| DISK)?;
    if !disk::is_private_file(&meta)
        || meta.mode() & 0o7777 != 0o600
        || meta.len() > super::attachment_index::MAX_BYTES
        || !disk::same_inode(&directory(root)?, DIRECTORY, dir)
        || !disk::same_inode(dir, temp.as_str(), file)
    {
        return Err(CHANGED.into());
    }
    fs::unlinkat(dir, temp.as_str(), AtFlags::empty()).map_err(|_| DISK.into())
}

struct Expected<'a> {
    name: &'a str,
    digest: Hex32,
    len: u64,
}

impl<'a> Expected<'a> {
    fn new(name: &'a str, digest: &str, len: u64) -> Result<Self, String> {
        let limit = disk_format::versions::ENVELOPE_OVERHEAD..=super::attachment_index::MAX_BYTES;
        if !limit.contains(&len) || Hex32::from_hex(name).is_err() {
            return Err(INVALID.into());
        }
        let digest = Hex32::from_hex(digest).map_err(|_| INVALID)?;
        Ok(Self { name, digest, len })
    }

    fn verify(&self, source: impl Read, mut target: impl Write) -> Result<(), String> {
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 64 * 1024];
        let mut read = 0;
        let mut input = source.take(self.len + 1);
        loop {
            let n = input.read(&mut buffer).map_err(|_| DISK)?;
            if n == 0 {
                break;
            }
            read += n as u64;
            if read > self.len {
                return Err(MISMATCH.into());
            }
            hash.update(&buffer[..n]);
            target.write_all(&buffer[..n]).map_err(|_| DISK)?;
        }
        if read != self.len || Hex32::from_bytes(hash.finalize().into()) != self.digest {
            return Err(MISMATCH.into());
        }
        Ok(())
    }

    fn checked_path(&self, root: &Path, dir: &File, file: &File) -> Result<PathBuf, String> {
        let meta = file.metadata().map_err(|_| DISK)?;
        if !disk::is_private_file(&meta)
            || meta.len() != self.len
            || !disk::same_inode(&directory(root)?, DIRECTORY, dir)
            || !disk::same_inode(dir, self.name, file)
        {
            return Err(CHANGED.into());
        }
        Ok(root.join(DIRECTORY).join(self.name))
    }

    fn existing(&self, root: &Path, dir: &File) -> Result<Option<PathBuf>, String> {
        let Some(file) = open(dir, OsStr::new(self.name), self.len)? else {
            return Ok(None);
        };
        self.verify(&file, io::sink())?;
        self.checked_path(root, dir, &file).map(Some)
    }

    fn install(&self, root: &Path, source: impl Read) -> Result<PathBuf, String> {
        let dir = store(root, true)?.ok_or(DISK)?;
        let temp = claim(root, &dir)?;
        if disk::entry_present(&dir, self.name).map_err(|_| DISK)? {
            os_compat::unlock(&dir).map_err(|_| DISK)?;
            self.verify(source, io::sink())?;
            dir.sync_all().map_err(|_| DISK)?;
            return self.existing(root, &dir)?.ok_or_else(|| CHANGED.into());
        }
        let temp = temp.as_str();
        let file = disk::open_private_at(
            &dir,
            temp,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
            Mode::from_bits_truncate(0o600),
            DISK,
        )?;
        os_compat::try_lock(&file).map_err(|_| DISK)?;
        let result: Result<bool, String> = (|| {
            self.verify(source, &file)?;
            file.sync_all().map_err(|_| DISK)?;
            if !disk::same_inode(&dir, temp, &file) {
                return Err(CHANGED.into());
            }
            match fs::renameat_with(&dir, temp, &dir, self.name, RenameFlags::NOREPLACE) {
                Ok(()) => Ok(true),
                Err(Errno::EXIST) => Ok(false),
                Err(_) => Err(DISK.into()),
            }
        })();
        if disk::same_inode(&dir, temp, &file) {
            discard(root, &dir, &file)?;
        }
        dir.sync_all().map_err(|_| DISK)?;
        os_compat::unlock(&dir).map_err(|_| DISK)?;
        let installed = result?;
        if installed {
            self.checked_path(root, &dir, &file)
        } else {
            // A concurrent publication only wins if the exact bytes match.
            self.existing(root, &dir)?.ok_or_else(|| CHANGED.into())
        }
    }
}
