//! The operating system calls LastDB makes that a browser (WASI) build lacks.
//!
//! On Unix every name here is the real one, so a native build behaves as if it called the
//! standard library. Elsewhere each missing call has a stand-in for the one place that build
//! runs: one node in one browser page. The page gives the node its files, keeps a second tab
//! out with a Web Lock, and has no users, file modes, processes or signals.

mod file;
pub mod unix;

pub use file::{
    duplicate, lock, process_id, set_path_permissions, set_permissions, try_lock, unlock,
};

/// `tokio::signal::unix` for a target with no signals. A signal never arrives.
#[cfg(not(unix))]
pub mod signal;
