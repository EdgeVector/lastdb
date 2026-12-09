//! In-process node for an app that links LastDB.
//!
//! Record get, put, and list run on the open store. With the `embedded`
//! feature, a device that fell behind the relay closes that store, opens it
//! again, and replays from the relay in this process. The shipping daemon
//! does not call this module: it re-execs.

mod catch_up;
#[cfg(feature = "embedded")]
mod databases;
#[cfg(feature = "embedded")]
mod phrase;
#[cfg(feature = "embedded")]
mod publish;
mod records;
#[cfg(feature = "embedded")]
mod restore;
#[cfg(feature = "embedded")]
mod setup;
#[cfg(feature = "embedded")]
mod social;
#[cfg(feature = "embedded")]
mod social_file;

#[cfg(feature = "embedded")]
pub use databases::ListedDatabase;
#[cfg(feature = "embedded")]
pub use restore::restore_from_recovery_phrase;
#[cfg(feature = "embedded")]
pub use social::{SocialAddress, SocialBytes, SocialRecord, SocialWrite};

use std::path::Path;
#[cfg(feature = "embedded")]
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use crate::host::{lock_home, HomeLock, Host};

/// One open home. The lock is held until this value is dropped.
pub struct Node {
    rt: tokio::runtime::Runtime,
    #[cfg(feature = "embedded")]
    home: PathBuf,
    host: Mutex<Option<Arc<Host>>>,
    _lock: HomeLock,
}

impl Node {
    /// Open `data_dir` and boot every database in that home.
    ///
    /// # Errors
    ///
    /// The home cannot be locked or a database cannot be opened.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, String> {
        let home = data_dir.as_ref();
        if home.as_os_str().is_empty() {
            return Err("data_dir is empty".into());
        }
        let lock = lock_home(home)?;
        let rt = runtime()?;
        let host = catch_up::boot_host(&rt, home)?;
        Ok(Self {
            rt,
            #[cfg(feature = "embedded")]
            home: home.to_path_buf(),
            host: Mutex::new(Some(host)),
            _lock: lock,
        })
    }

    /// One sync turn, and no pause. When this build catches up in process and
    /// a database fell behind, that catch-up runs before this returns.
    ///
    /// # Errors
    ///
    /// The node is closed, or the in-process catch-up could not reopen the store.
    pub fn sync_tick(&self) -> Result<(), String> {
        let host = Arc::clone(&self.current()?);
        self.rt.block_on(crate::log_sync::sync_once(&host));
        drop(host);
        #[cfg(feature = "embedded")]
        if crate::in_process::requested() {
            return self.catch_up_in_process();
        }
        Ok(())
    }

    /// Write `body` at `key` in the app namespace. The record lives in the
    /// schema `{namespace}/Item`.
    ///
    /// # Errors
    ///
    /// The namespace or the write was refused.
    pub fn put(&self, namespace: &str, key: &str, body: &str) -> Result<(), String> {
        records::put(&self.rt, &self.current()?, namespace, key, body)
    }

    /// The body stored at `key`, or `None` when the key holds no live record.
    ///
    /// # Errors
    ///
    /// The namespace or the read was refused.
    pub fn get(&self, namespace: &str, key: &str) -> Result<Option<String>, String> {
        records::get(&self.rt, &self.current()?, namespace, key)
    }

    /// Primary keys of the app namespace, in key order, up to 4096.
    ///
    /// # Errors
    ///
    /// The namespace was refused, or the namespace holds more than 4096 keys.
    pub fn list(&self, namespace: &str) -> Result<Vec<String>, String> {
        records::list(&self.rt, &self.current()?, namespace)
    }

    /// Close the store, open it again, and replay from the relay.
    ///
    /// This is compiled to run only with the `embedded` feature. It does not
    /// replace the process.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, the store stayed held, or the home
    /// did not open again.
    pub fn catch_up_in_process(&self) -> Result<(), String> {
        #[cfg(feature = "embedded")]
        {
            catch_up::run(self)
        }
        #[cfg(not(feature = "embedded"))]
        {
            Err("in-process catch-up is compiled only with the embedded feature".into())
        }
    }

    /// Copy this home's identity into a fresh `destination` and restore its
    /// database from `relay_url`. The restored home is a second device. It is
    /// not opened.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, or the relay holds nothing to restore.
    #[cfg(feature = "embedded")]
    pub fn restore_peer(&self, destination: &Path, relay_url: &str) -> Result<(), String> {
        publish::restore_peer(self, destination, relay_url)
    }

    /// Publish a snapshot of this home and sweep the log entries it covers.
    ///
    /// The call runs sync turns until the sweep has finished. It does not sleep.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, the snapshot was refused, or the sweep
    /// did not finish.
    #[cfg(feature = "embedded")]
    pub fn publish_snapshot_and_sweep(&self) -> Result<(), String> {
        publish::publish_and_sweep(self)
    }

    /// Leave the behind mark the sync loop leaves, without re-exec. The proof
    /// uses this. A later `catch_up_in_process` or `sync_tick` recovers.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, or the node is closed.
    pub fn force_fall_behind(&self) -> Result<(), String> {
        #[cfg(feature = "embedded")]
        {
            let host = self.current()?;
            let id = host.owned.default_id().to_owned();
            crate::log_sync::note_database_behind(&host, &id);
            Ok(())
        }
        #[cfg(not(feature = "embedded"))]
        {
            Err("fall-behind is caught up in process only with the embedded feature".into())
        }
    }

    pub(super) fn current(&self) -> Result<Arc<Host>, String> {
        self.host
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| "the node is closed".to_owned())
    }

    #[cfg(feature = "embedded")]
    pub(super) fn take_host(&self) -> Result<Arc<Host>, String> {
        self.host
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| "the node is closed".to_owned())
    }

    #[cfg(feature = "embedded")]
    pub(super) fn install_host(&self, host: Arc<Host>) {
        *self.host.lock().unwrap_or_else(PoisonError::into_inner) = Some(host);
    }

    #[cfg(feature = "embedded")]
    pub(super) fn home(&self) -> &Path {
        &self.home
    }

    #[cfg(feature = "embedded")]
    pub(super) fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.rt
    }
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(64 * 1024 * 1024);
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(stack)
        .build()
        .map_err(|error| format!("tokio runtime construction failed: {error}"))
}
