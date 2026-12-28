//! The standard library calls that answer "not supported", or panic, on WASI.

use std::fs::{File, Permissions, TryLockError};
use std::io;
use std::path::Path;

/// `File::try_clone`. WASI has no `dup`, and the standard library answers "not supported".
/// Off Unix the second handle reads a private copy of the bytes. The copy is made in
/// `scratch` and removed at once: an open handle still reads a removed file.
///
/// # Errors
///
/// The second handle could not be made.
pub fn duplicate(file: &File, scratch: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        let _ = scratch;
        file.try_clone()
    }
    #[cfg(not(unix))]
    {
        use crate::unix::fs::FileExt;
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let length = usize::try_from(file.metadata()?.len()).map_err(io::Error::other)?;
        let mut bytes = vec![0; length];
        file.read_exact_at(&mut bytes, 0)?;
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = scratch.join(format!(".held-{next}"));
        std::fs::write(&path, &bytes)?;
        let copy = File::open(&path);
        std::fs::remove_file(&path)?;
        copy
    }
}

/// `std::process::id`. WASI has no process ids and the standard library panics there.
#[must_use]
pub fn process_id() -> u32 {
    #[cfg(unix)]
    {
        std::process::id()
    }
    #[cfg(not(unix))]
    {
        1
    }
}

/// `std::fs::set_permissions`. Off Unix there are no modes to set.
///
/// # Errors
///
/// The permissions of `path` could not be set.
pub fn set_path_permissions(path: impl AsRef<Path>, permissions: Permissions) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::set_permissions(path, permissions)
    }
    #[cfg(not(unix))]
    {
        let _ = (path.as_ref(), permissions);
        Ok(())
    }
}

/// `File::set_permissions`. Off Unix there are no modes to set.
///
/// # Errors
///
/// The permissions of `file` could not be set.
pub fn set_permissions(file: &File, permissions: Permissions) -> io::Result<()> {
    #[cfg(unix)]
    {
        file.set_permissions(permissions)
    }
    #[cfg(not(unix))]
    {
        let _ = (file, permissions);
        Ok(())
    }
}

/// `File::try_lock`. Off Unix every file lock is free: one page owns the home.
///
/// This does not separate two tasks of one node either. See `lastdb_wasm/README.md`.
///
/// # Errors
///
/// Another holder has the lock, or the file could not be locked.
pub fn try_lock(file: &File) -> Result<(), TryLockError> {
    #[cfg(unix)]
    {
        file.try_lock()
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// `File::lock`. Off Unix every file lock is free, as for [`try_lock`].
///
/// # Errors
///
/// The file could not be locked.
pub fn lock(file: &File) -> io::Result<()> {
    #[cfg(unix)]
    {
        file.lock()
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// `File::unlock`.
///
/// # Errors
///
/// The file could not be unlocked.
pub fn unlock(file: &File) -> io::Result<()> {
    #[cfg(unix)]
    {
        file.unlock()
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}
