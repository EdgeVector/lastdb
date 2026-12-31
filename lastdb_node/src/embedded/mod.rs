//! In-process node for an app that links LastDB.
//!
//! Record get, put, and list run on the open store. The shipping daemon does
//! not call this module.

#[cfg(feature = "embedded")]
mod changes;
#[cfg(feature = "embedded")]
mod databases;
#[cfg(feature = "embedded")]
mod direct_r2;
#[cfg(feature = "embedded")]
mod enrollment;
#[cfg(feature = "embedded")]
mod mailbox;
#[cfg(feature = "embedded")]
mod member_write;
#[cfg(all(feature = "embedded", target_os = "wasi"))]
mod page_signature;
#[cfg(feature = "embedded")]
mod phrase;
mod records;
#[cfg(feature = "embedded")]
mod restore;
#[cfg(feature = "embedded")]
mod setup;
#[cfg(feature = "embedded")]
mod share;
#[cfg(feature = "embedded")]
mod social;
#[cfg(feature = "embedded")]
mod social_file;
#[cfg(feature = "embedded")]
mod sync_turn;
mod worker;

#[cfg(feature = "embedded")]
pub use crate::log_sync::{DatabaseSync, SyncOutcome, SyncReport};
#[cfg(feature = "embedded")]
pub use changes::{ChangedRecord, ChangesPage};
#[cfg(feature = "embedded")]
pub use databases::ListedDatabase;
#[cfg(feature = "embedded")]
pub use direct_r2::{
    open_with_relay as open_direct_r2, open_with_seed as open_direct_r2_with_seed,
    restore_from_recovery_phrase as restore_from_recovery_phrase_direct_r2,
};
#[cfg(feature = "embedded")]
pub use mailbox::{MailboxIdentity, OpenedMailbox};
#[cfg(feature = "embedded")]
pub use member_write::{DeleteResult, WriteResult, WriteState};
#[cfg(all(feature = "embedded", target_os = "wasi"))]
pub use page_signature::RelayQuestion;
#[cfg(feature = "embedded")]
pub use restore::restore_from_recovery_phrase;
#[cfg(feature = "embedded")]
pub use share::{GrantMember, ListedGrants, SignedGrant};
#[cfg(feature = "embedded")]
pub use social::{SocialAddress, SocialBytes, SocialRecord, SocialWrite};

use std::path::Path;
#[cfg(feature = "embedded")]
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock, RwLockWriteGuard};
use std::time::Duration;

use zeroize::Zeroizing;

use crate::host::{lock_home, HomeLock, Host};
use worker::normalize_relay_url;
pub(crate) use worker::{run_on_worker, runtime};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
// A browser build takes every thread's stack from one shared memory that stops at 1 GiB.
pub(super) const WORKER_STACK_BYTES: usize = if cfg!(target_os = "wasi") {
    8 * 1024 * 1024
} else {
    64 * 1024 * 1024
};
pub(super) const WORKER_THREADS: usize = 2;

/// One open home. The lock is held until this value is dropped.
pub struct Node {
    rt: tokio::runtime::Runtime,
    #[cfg(feature = "embedded")]
    home: PathBuf,
    /// The relay URL this node was opened with.
    #[cfg(feature = "embedded")]
    relay_url: Option<String>,
    host: RwLock<Option<Arc<Host>>>,
    #[cfg(feature = "embedded")]
    flight: sync_turn::Flight,
    #[cfg(feature = "embedded")]
    direct: direct_r2::DirectHandle,
    _lock: HomeLock,
}

impl Node {
    /// Open `data_dir` and boot every database in that home.
    ///
    /// # Errors
    ///
    /// The home cannot be locked or a database cannot be opened.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, String> {
        Self::open_at(data_dir, None, None)
    }

    /// Open `data_dir` against the LastDB Cloud API or the relay on this machine that
    /// `relay_url` names.
    ///
    /// An empty `relay_url` leaves the relay unset. The first relay on this machine is the
    /// one every node of this process uses.
    ///
    /// # Errors
    ///
    /// The relay URL is invalid, the home cannot be locked, or a database
    /// cannot be opened.
    pub fn open_with_relay(
        data_dir: impl AsRef<Path>,
        relay_url: Option<String>,
    ) -> Result<Self, String> {
        Self::open_at(data_dir, None, relay_url)
    }

    /// Open `data_dir` with a seed the host holds in memory.
    ///
    /// Does not write `identity.key`. The shipping daemon does not call this.
    ///
    /// # Errors
    ///
    /// The seed is not 32 bytes, the relay URL is invalid, the home cannot be
    /// locked, or a database cannot be opened.
    #[cfg(feature = "embedded")]
    pub fn open_with_seed(
        data_dir: impl AsRef<Path>,
        relay_url: Option<String>,
        seed: Vec<u8>,
    ) -> Result<Self, String> {
        let seed = Zeroizing::new(seed);
        let bytes: [u8; 32] = seed
            .as_slice()
            .try_into()
            .map_err(|_| "the node seed is 32 bytes".to_string())?;
        let seed = Zeroizing::new(bytes);
        Self::open_at(data_dir, Some(&seed), relay_url)
    }

    fn open_at(
        data_dir: impl AsRef<Path>,
        seed: Option<&Zeroizing<[u8; 32]>>,
        relay_url: Option<String>,
    ) -> Result<Self, String> {
        let home = data_dir.as_ref();
        if home.as_os_str().is_empty() {
            return Err("data_dir is empty".into());
        }
        let relay_url = normalize_relay_url(relay_url)?;
        let lock = lock_home(home)?;
        let rt = runtime()?;
        #[cfg(feature = "embedded")]
        direct_r2::prepare(home, seed, relay_url.as_deref())?;
        #[cfg(not(feature = "embedded"))]
        drop(relay_url);
        let host = boot(&rt, home, seed)?;
        Ok(Self {
            rt,
            #[cfg(feature = "embedded")]
            home: home.to_path_buf(),
            #[cfg(feature = "embedded")]
            relay_url,
            host: RwLock::new(Some(host)),
            #[cfg(feature = "embedded")]
            flight: sync_turn::Flight::default(),
            #[cfg(feature = "embedded")]
            direct: direct_r2::empty_handle(),
            _lock: lock,
        })
    }

    /// Flush and close every open database on this node. Safe to call more than once.
    ///
    /// # Errors
    ///
    /// A database did not flush cleanly before the close timeout.
    pub fn close(&self) -> Result<(), String> {
        let host = self.write_host().take();
        #[cfg(feature = "embedded")]
        {
            crate::host::recovery::clear_unconfirmed(&self.home);
            direct_r2::close(&self.direct);
        }
        let Some(host) = host else {
            return Ok(());
        };
        run_on_worker(&self.rt, async move {
            tokio::time::timeout(
                CLOSE_TIMEOUT,
                async move { host.shutdown_databases().await },
            )
            .await
            .map_err(|_| "closing the node timed out".to_owned())?
        })
    }

    /// Write `body` at `key` in the app namespace. The record lives in the
    /// schema `{namespace}/Item`.
    ///
    /// # Errors
    ///
    /// The namespace or the write was refused.
    pub fn put(&self, namespace: &str, key: &str, body: &str) -> Result<(), String> {
        self.with_host(|host| records::put(&self.rt, host, namespace, key, body))
    }

    /// The body stored at `key`, or `None` when the key holds no live record.
    ///
    /// # Errors
    ///
    /// The namespace or the read was refused.
    pub fn get(&self, namespace: &str, key: &str) -> Result<Option<String>, String> {
        self.with_host(|host| records::get(&self.rt, host, namespace, key))
    }

    /// Primary keys of the app namespace, in key order, up to 4096.
    ///
    /// # Errors
    ///
    /// The namespace was refused, or the namespace holds more than 4096 keys.
    pub fn list(&self, namespace: &str) -> Result<Vec<String>, String> {
        self.with_host(|host| records::list(&self.rt, host, namespace))
    }

    pub(super) fn with_host<T>(
        &self,
        f: impl FnOnce(&Arc<Host>) -> Result<T, String>,
    ) -> Result<T, String> {
        let guard = self.host.read().unwrap_or_else(PoisonError::into_inner);
        let host = guard
            .as_ref()
            .ok_or_else(|| "the node is closed".to_owned())?;
        f(host)
    }

    pub(super) fn write_host(&self) -> RwLockWriteGuard<'_, Option<Arc<Host>>> {
        self.host.write().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(feature = "embedded")]
    pub(super) fn home(&self) -> &Path {
        &self.home
    }

    #[cfg(feature = "embedded")]
    pub(super) fn relay_url(&self) -> Option<&str> {
        self.relay_url.as_deref()
    }

    #[cfg(feature = "embedded")]
    pub(super) fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.rt
    }

    #[cfg(feature = "embedded")]
    fn direct_handle(&self) -> direct_r2::DirectHandle {
        Arc::clone(&self.direct)
    }

    /// Build a node over a host that is booted already.
    #[cfg(feature = "embedded")]
    pub(super) fn from_direct_parts(
        rt: tokio::runtime::Runtime,
        home: PathBuf,
        relay_url: Option<String>,
        host: Arc<Host>,
        lock: HomeLock,
    ) -> Self {
        Self {
            rt,
            home,
            relay_url,
            host: RwLock::new(Some(host)),
            flight: sync_turn::Flight::default(),
            direct: direct_r2::empty_handle(),
            _lock: lock,
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            tracing::warn!(target: "lastdb_node::embedded", %error, "embedded node close on drop failed");
        }
    }
}

/// Open every database of the home on a worker, which has the stack that needs.
pub(super) fn boot(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    seed: Option<&Zeroizing<[u8; 32]>>,
) -> Result<Arc<Host>, String> {
    let home = home.to_path_buf();
    let seed = seed.cloned();
    run_on_worker(rt, async move {
        match seed {
            Some(seed) => Host::boot_with_seed(&home, seed).await,
            None => Host::boot(&home).await,
        }
        .map(Arc::new)
    })
}
