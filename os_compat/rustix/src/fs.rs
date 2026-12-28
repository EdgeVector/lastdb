//! `rustix::fs` for WASI preview 1.

pub use ::rustix::fs::*;
use ::rustix::io;
use std::os::fd::AsFd;

pub enum FlockOperation {
    LockShared,
    LockExclusive,
    Unlock,
    NonBlockingLockShared,
    NonBlockingLockExclusive,
    NonBlockingUnlock,
}

/// One page owns the home, so the lock is always free.
///
/// # Errors
///
/// Never.
pub fn flock<Fd: AsFd>(_fd: Fd, _operation: FlockOperation) -> io::Result<()> {
    Ok(())
}

pub struct StatVfs {
    pub f_bsize: u64,
    pub f_frsize: u64,
    pub f_blocks: u64,
    pub f_bfree: u64,
    pub f_bavail: u64,
}

/// The node cannot ask the browser for its storage quota, so this reports 1 GiB free.
///
/// # Errors
///
/// Never.
pub fn statvfs<P: ::rustix::path::Arg>(_path: P) -> io::Result<StatVfs> {
    Ok(StatVfs {
        f_bsize: 4096,
        f_frsize: 4096,
        f_blocks: 1 << 20,
        f_bfree: 1 << 18,
        f_bavail: 1 << 18,
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RenameFlags(u32);

impl RenameFlags {
    pub const NOREPLACE: Self = Self(1);
    #[must_use]
    pub const fn empty() -> Self {
        Self(0)
    }
}

/// There are no modes to set.
///
/// # Errors
///
/// Never.
pub fn fchmod<Fd: AsFd, M>(_fd: Fd, _mode: M) -> io::Result<()> {
    Ok(())
}

/// WASI preview 1 has no "do not replace" rename, so this looks for the target first. The two
/// steps are not one: only a caller that owns the target name may rely on them.
///
/// # Errors
///
/// The target exists and `flags` asks to keep it, or the rename failed.
pub fn renameat_with<P, Q, PFd, QFd>(
    old_dir: PFd,
    old: P,
    new_dir: QFd,
    new: Q,
    flags: RenameFlags,
) -> io::Result<()>
where
    P: ::rustix::path::Arg,
    Q: ::rustix::path::Arg,
    PFd: AsFd,
    QFd: AsFd,
{
    let new = new.into_c_str()?;
    if flags == RenameFlags::NOREPLACE {
        match ::rustix::fs::statat(new_dir.as_fd(), &*new, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => return Err(io::Errno::EXIST),
            Err(io::Errno::NOENT) => {}
            Err(error) => return Err(error),
        }
    }
    ::rustix::fs::renameat(old_dir, old, new_dir, &*new)
}
