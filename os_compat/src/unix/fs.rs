//! `std::os::unix::fs` for a target without Unix. Modes and owners do not exist there, so
//! setting one does nothing and reading one gives the private value LastDB expects.

use std::fs::{DirBuilder, File, Metadata, OpenOptions, Permissions};
use std::io;
use std::time::UNIX_EPOCH;

pub trait OpenOptionsExt {
    fn mode(&mut self, mode: u32) -> &mut Self;
    fn custom_flags(&mut self, flags: i32) -> &mut Self;
}
impl OpenOptionsExt for OpenOptions {
    fn mode(&mut self, _mode: u32) -> &mut Self {
        self
    }
    fn custom_flags(&mut self, _flags: i32) -> &mut Self {
        self
    }
}

pub trait DirBuilderExt {
    fn mode(&mut self, mode: u32) -> &mut Self;
}
impl DirBuilderExt for DirBuilder {
    fn mode(&mut self, _mode: u32) -> &mut Self {
        self
    }
}

pub trait PermissionsExt {
    fn mode(&self) -> u32;
    fn set_mode(&mut self, mode: u32);
    fn from_mode(mode: u32) -> Self;
}
impl PermissionsExt for Permissions {
    fn mode(&self) -> u32 {
        0o600
    }
    fn set_mode(&mut self, _mode: u32) {}
    /// The standard library makes no `Permissions` from a number here, so this copies the
    /// root folder's. Nothing applies the value: see `set_permissions` of this crate.
    fn from_mode(_mode: u32) -> Self {
        match std::fs::metadata("/").or_else(|_| std::fs::metadata(".")) {
            Ok(meta) => meta.permissions(),
            Err(error) => panic!("no folder to copy permissions from: {error}"),
        }
    }
}

pub trait MetadataExt {
    fn dev(&self) -> u64;
    fn ino(&self) -> u64;
    fn mode(&self) -> u32;
    fn nlink(&self) -> u64;
    fn uid(&self) -> u32;
    fn gid(&self) -> u32;
    fn size(&self) -> u64;
    fn blocks(&self) -> u64;
    fn blksize(&self) -> u64;
    fn mtime(&self) -> i64;
    fn mtime_nsec(&self) -> i64;
}
impl MetadataExt for Metadata {
    fn dev(&self) -> u64 {
        0
    }
    /// Always 0, so two files cannot be told apart by identity here.
    fn ino(&self) -> u64 {
        0
    }
    fn mode(&self) -> u32 {
        if self.is_dir() {
            0o040_700
        } else {
            0o100_600
        }
    }
    fn nlink(&self) -> u64 {
        1
    }
    fn uid(&self) -> u32 {
        0
    }
    fn gid(&self) -> u32 {
        0
    }
    fn size(&self) -> u64 {
        self.len()
    }
    fn blocks(&self) -> u64 {
        self.len().div_ceil(512)
    }
    fn blksize(&self) -> u64 {
        4096
    }
    fn mtime(&self) -> i64 {
        since_epoch(self).map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
    }
    fn mtime_nsec(&self) -> i64 {
        since_epoch(self).map_or(0, |d| i64::from(d.subsec_nanos()))
    }
}

fn since_epoch(meta: &Metadata) -> Option<std::time::Duration> {
    meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()
}

pub trait FileExt {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize>;

    /// # Errors
    ///
    /// The file ended or the read failed.
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read_at(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// # Errors
    ///
    /// The write failed.
    fn write_all_at(&self, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write_at(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    buf = &buf[n..];
                    offset += n as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}
impl FileExt for File {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        Ok(rustix::io::pread(self, buf, offset)?)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        Ok(rustix::io::pwrite(self, buf, offset)?)
    }
}
