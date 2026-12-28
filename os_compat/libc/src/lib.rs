//! `libc`, with the calls WASI lacks filled in.
//!
//! A crate that calls `libc` takes this one in its place off Unix, in its crate root:
//! `#[cfg(not(unix))] extern crate os_compat_libc as libc;`

pub use ::libc::*;

#[cfg(not(unix))]
pub use missing::*;

#[cfg(not(unix))]
mod missing {
    pub const LOCK_SH: i32 = 1;
    pub const LOCK_EX: i32 = 2;
    pub const LOCK_NB: i32 = 4;
    pub const LOCK_UN: i32 = 8;
    pub const SIGKILL: i32 = 9;
    pub const SIGTERM: i32 = 15;

    /// # Safety
    /// Always safe: it only returns a constant.
    #[must_use]
    pub unsafe fn geteuid() -> u32 {
        0
    }

    /// # Safety
    /// Always safe: there is no other process to signal, so it reports failure.
    #[must_use]
    pub unsafe fn kill(_pid: i32, _signal: i32) -> i32 {
        -1
    }

    /// # Safety
    /// Always safe: one page owns the home, so the lock is always free.
    #[must_use]
    pub unsafe fn flock(_fd: i32, _operation: i32) -> i32 {
        0
    }
}
