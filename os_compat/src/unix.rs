//! `std::os::unix`, or its stand-in.

#[cfg(unix)]
pub use std::os::unix::*;

#[cfg(not(unix))]
pub mod fs;

#[cfg(not(unix))]
pub mod io {
    pub use std::os::fd::*;
}

#[cfg(not(unix))]
pub mod process {
    /// The `CommandExt` calls LastDB makes. A browser cannot start a process at all.
    pub trait CommandExt {
        fn process_group(&mut self, group: i32) -> &mut std::process::Command;
        fn exec(&mut self) -> std::io::Error;
    }

    impl CommandExt for std::process::Command {
        fn process_group(&mut self, _group: i32) -> &mut std::process::Command {
            self
        }
        fn exec(&mut self) -> std::io::Error {
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "a browser worker cannot replace its program",
            )
        }
    }
}
