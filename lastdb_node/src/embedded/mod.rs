//! In-process node for an app that links LastDB.
//!
//! Record get, put, and list run on the open store. With the `embedded`
//! feature, a device that fell behind the relay closes that store, opens it
//! again, and replays from the relay in this process. The shipping daemon
//! does not call this module: it re-execs.

mod catch_up;
#[cfg(feature = "embedded")]
mod databases;
#[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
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
#[cfg(feature = "embedded")]
mod publish;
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
mod sync_turn;
mod worker;

#[cfg(feature = "embedded")]
pub use databases::ListedDatabase;
#[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
pub use direct_r2::{
    open_with_relay as open_direct_r2, open_with_seed as open_direct_r2_with_seed,
    restore_from_recovery_phrase as restore_from_recovery_phrase_direct_r2,
};
#[cfg(feature = "embedded")]
pub use mailbox::{MailboxIdentity, OpenedMailbox};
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
use worker::{normalize_relay_url, run_on_worker, runtime};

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
    /// Set when the host supplied the seed. Reopen uses it and does not create
    /// `identity.key`.
    #[cfg(feature = "embedded")]
    external_seed: Option<Zeroizing<[u8; 32]>>,
    /// Per-node relay URL override preserved across in-process reopens.
    #[cfg(feature = "embedded")]
    relay_url: Option<String>,
    host: RwLock<Option<Arc<Host>>>,
    /// What [`Self::sync_changed`] keeps between turns.
    versions: std::sync::Mutex<crate::log_sync::Versions>,
    #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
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

    /// Open `data_dir` with an optional per-node relay URL override.
    ///
    /// An empty `relay_url` leaves the relay unset. Non-empty URLs must use
    /// `https://` or loopback `http://`.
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
    /// Does not write `identity.key`. A later catch-up uses the same
    /// seed and relay URL. The shipping daemon does not call this.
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
        #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
        let host = {
            let direct = direct_r2::prepare_automatic(home, seed, relay_url.as_deref())?;
            let host_relay = if direct { None } else { relay_url.as_deref() };
            let host = boot_open(&rt, home, seed, host_relay)?;
            direct_r2::prepare_first_snapshots(&rt, &host)?;
            host
        };
        #[cfg(not(all(feature = "embedded", feature = "direct-r2-dev")))]
        let host = boot_open(&rt, home, seed, relay_url.as_deref())?;
        Ok(Self {
            rt,
            #[cfg(feature = "embedded")]
            home: home.to_path_buf(),
            #[cfg(feature = "embedded")]
            external_seed: seed.cloned(),
            #[cfg(feature = "embedded")]
            relay_url,
            host: RwLock::new(Some(host)),
            versions: std::sync::Mutex::default(),
            #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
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
            crate::in_process::clear(&self.home);
        }
        #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
        {
            direct_r2::close(&self.direct);
        }
        let Some(host) = host else {
            return Ok(());
        };
        run_on_worker(&self.rt, async move {
            tokio::time::timeout(CLOSE_TIMEOUT, async move {
                #[cfg(feature = "embedded")]
                crate::log_sync::stop_snapshot_lanes_for_home(&host.home).await;
                host.shutdown_databases().await
            })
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

    /// Leave the behind mark the sync loop leaves, without re-exec. The proof
    /// uses this. A later `catch_up_in_process` or `sync_tick` recovers.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, or the node is closed.
    pub fn force_fall_behind(&self) -> Result<(), String> {
        #[cfg(feature = "embedded")]
        {
            self.with_host(|host| {
                let id = host.owned.default_id().to_owned();
                crate::log_sync::note_database_behind(host, &id);
                Ok(())
            })
        }
        #[cfg(not(feature = "embedded"))]
        {
            Err("fall-behind is caught up in process only with the embedded feature".into())
        }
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
    pub(super) fn external_seed(&self) -> Option<Zeroizing<[u8; 32]>> {
        self.external_seed.clone()
    }

    #[cfg(feature = "embedded")]
    pub(super) fn relay_url(&self) -> Option<&str> {
        self.relay_url.as_deref()
    }

    #[cfg(feature = "embedded")]
    pub(super) fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.rt
    }

    #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
    fn direct_handle(&self) -> direct_r2::DirectHandle {
        Arc::clone(&self.direct)
    }

    /// Build a node already booted for direct R2 (no host relay override).
    #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
    pub(super) fn from_direct_parts(
        rt: tokio::runtime::Runtime,
        home: PathBuf,
        external_seed: Option<Zeroizing<[u8; 32]>>,
        relay_url: Option<String>,
        host: Arc<Host>,
        lock: HomeLock,
    ) -> Self {
        Self {
            rt,
            home,
            external_seed,
            relay_url,
            host: RwLock::new(Some(host)),
            versions: std::sync::Mutex::default(),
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

fn boot_open(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    seed: Option<&Zeroizing<[u8; 32]>>,
    relay_url: Option<&str>,
) -> Result<Arc<Host>, String> {
    #[cfg(feature = "embedded")]
    if let Some(seed) = seed {
        return catch_up::boot_host_with_seed(rt, home, seed, relay_url);
    }
    #[cfg(not(feature = "embedded"))]
    let _ = seed;
    catch_up::boot_host(rt, home, relay_url)
}
