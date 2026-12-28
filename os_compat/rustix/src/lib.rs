//! `rustix`, with the calls WASI lacks filled in.
//!
//! A crate that calls `rustix` takes this one in its place off Unix, in its crate root:
//! `#[cfg(not(unix))] extern crate os_compat_rustix as rustix;`

pub use ::rustix::*;

#[cfg(not(unix))]
pub mod fs;

#[cfg(not(unix))]
pub mod process {
    pub use ::rustix::process::*;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub struct Uid(u32);

    impl Uid {
        #[must_use]
        pub fn as_raw(self) -> u32 {
            self.0
        }
        #[must_use]
        pub fn is_root(self) -> bool {
            false
        }
    }

    /// There are no users in a browser worker. Every file belongs to user 0.
    #[must_use]
    pub fn geteuid() -> Uid {
        Uid(0)
    }
}
