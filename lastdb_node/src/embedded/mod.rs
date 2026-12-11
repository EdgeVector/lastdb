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
use std::sync::{Arc, PoisonError, RwLock, RwLockWriteGuard};
use std::time::Duration;

use tracing::Instrument as _;
use zeroize::Zeroizing;

use crate::host::{lock_home, HomeLock, Host};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const WORKER_STACK_BYTES: usize = 64 * 1024 * 1024;
const WORKER_THREADS: usize = 2;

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

    /// One sync turn, and no pause. When this build catches up in process and
    /// a database fell behind, that catch-up runs before this returns.
    ///
    /// # Errors
    ///
    /// The node is closed, or the in-process catch-up could not reopen the store.
    pub fn sync_tick(&self) -> Result<(), String> {
        self.with_host(|host| {
            let host = Arc::clone(host);
            run_on_worker(&self.rt, async move {
                crate::log_sync::sync_once(&host).await;
                Ok(())
            })
        })?;
        #[cfg(feature = "embedded")]
        if crate::in_process::requested(&self.home) {
            return self.catch_up_in_process();
        }
        Ok(())
    }

    /// One sync turn that skips the databases the relay reports unchanged (`log.changed`), and
    /// returns the ids of the databases whose turn ran: the ones that may have changed. On a
    /// relay that does not serve `log.changed` every database runs and is returned. An embedded
    /// build that fell behind catches up in this process before returning.
    ///
    /// # Errors
    ///
    /// The node is closed, or catch-up could not reopen the store.
    pub fn sync_changed(&self) -> Result<Vec<String>, String> {
        let mut versions =
            std::mem::take(&mut *self.versions.lock().unwrap_or_else(PoisonError::into_inner));
        let ran = self.with_host(|host| {
            let host = Arc::clone(host);
            run_on_worker(&self.rt, async move {
                let ran = crate::log_sync::sync_changed(&host, &mut versions).await;
                Ok((ran, versions))
            })
        });
        let ran = match ran {
            Ok((ran, kept)) => {
                *self.versions.lock().unwrap_or_else(PoisonError::into_inner) = kept;
                ran
            }
            Err(err) => return Err(err),
        };
        #[cfg(feature = "embedded")]
        if crate::in_process::requested(&self.home) {
            self.catch_up_in_process()?;
        }
        Ok(ran)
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
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            tracing::warn!(target: "lastdb_node::embedded", %error, "embedded node close on drop failed");
        }
    }
}

fn normalize_relay_url(relay_url: Option<String>) -> Result<Option<String>, String> {
    match relay_url {
        None => Ok(None),
        Some(raw) if raw.is_empty() => Ok(None),
        Some(raw) => crate::cloud::validate_relay_url(&raw).map(Some),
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

pub(super) fn run_on_worker<F, T>(rt: &tokio::runtime::Runtime, future: F) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    rt.block_on(rt.spawn(future.in_current_span()))
        .map_err(|error| format!("embedded worker task failed: {error}"))?
}

pub(super) fn runtime() -> Result<tokio::runtime::Runtime, String> {
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(WORKER_STACK_BYTES);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKER_THREADS)
        .enable_all()
        .thread_stack_size(stack)
        .build()
        .map_err(|error| format!("tokio runtime construction failed: {error}"))
}
