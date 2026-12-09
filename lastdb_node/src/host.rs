//! Minimal-host boot, shutdown flush proof, identity keyfile, E2E keys, and `FoldDB` construction.

use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use zeroize::Zeroizing;

pub use crate::profile::{user_hash_from_pubkey, IDENTITY_KEY_FILE};

pub(crate) mod app_grants;
pub(crate) mod cloud_sync;
pub(crate) mod databases;
mod logging;
pub(crate) mod ops;
pub(crate) mod owned;
mod recovery;
mod select;

pub use logging::init_daemon_logging;
pub use recovery::{lock_home, HomeLock};
pub(crate) use select::NoDatabase;

const SHUTDOWN_FLUSH_READY_FILE: &str = disk_format::layout::SHUTDOWN_FLUSH_READY_FILE;
/// What a store says when another process holds its folder (`laststore`, the run home).
const HELD_BY_ANOTHER: &str = "another owner holds the home";

pub fn write_shutdown_flush_receipt(home: &Path, pid: u32, start_ts: u64) -> std::io::Result<()> {
    if pid == 0 || start_ts == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid shutdown flush receipt",
        ));
    }
    let tmp = home.join(format!(
        "{SHUTDOWN_FLUSH_READY_FILE}.tmp.{pid}.{}",
        fold_db::clock::unix_nanos_wide()
    ));
    let receipt = disk_format::dto_ops::ShutdownFlushReceipt {
        version: disk_format::versions::SHUTDOWN_FLUSH_READY_VERSION,
        pid,
        start_ts,
        flush_ok: true,
    };
    let bytes = serde_json::to_vec(&receipt).map_err(std::io::Error::other)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(disk_format::layout::PRIVATE_FILE_MODE)
        .custom_flags(libc::O_NOFOLLOW);
    let mut f = opts.open(&tmp)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        f.set_permissions(std::fs::Permissions::from_mode(
            disk_format::layout::PRIVATE_FILE_MODE,
        ))?;
    }
    f.write_all(&bytes).and_then(|()| f.sync_all())?;
    std::fs::rename(&tmp, home.join(SHUTDOWN_FLUSH_READY_FILE))?;
    std::fs::File::open(home)?.sync_all()
}

fn clear_prior_shutdown_proof(home: &Path) -> Result<(), String> {
    match std::fs::remove_file(home.join(SHUTDOWN_FLUSH_READY_FILE)) {
        Ok(()) => std::fs::File::open(home)
            .and_then(|d| d.sync_all())
            .map_err(|e| format!("could not clear prior shutdown proof: {e}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("could not clear prior shutdown proof: {e}")),
    }
}

pub struct Host {
    pub home: PathBuf,
    pub process_start_ts: u64,
    pub(crate) databases: databases::Table,
    pub keypair: Arc<Ed25519KeyPair>,
    pub user_hash: String,
    #[cfg(not(any(feature = "embedded", target_os = "ios")))]
    pub uds_workers: OnceLock<crate::lastdb_uds::UdsWorkerPool>,
    /// The app socket's pool. `/api/status` reports it beside [`Self::uds_workers`].
    #[cfg(not(any(feature = "embedded", target_os = "ios")))]
    pub app_uds_workers: OnceLock<crate::lastdb_uds::UdsWorkerPool>,
    pub(crate) cloud_sync: cloud_sync::CloudSyncTracker,
    pub(crate) owned: owned::Tables,
    pub(crate) app_grants: app_grants::AppGrants,
    pub(crate) ops: ops::Ops,
}

impl Host {
    pub async fn boot(home: &Path) -> Result<Self, String> {
        Self::boot_inner(home, false).await
    }

    /// Boot the staged home of a restore. The registry names the databases to restore, and
    /// each opens on the files installed for it, or empty. Every write is captured, and
    /// the home syncs from its first turn.
    #[doc(hidden)]
    pub async fn boot_for_restore(home: &Path) -> Result<Self, String> {
        Self::boot_inner(home, true).await
    }

    async fn boot_inner(home: &Path, signed_restore: bool) -> Result<Self, String> {
        owned::preflight_home(home)?;
        recovery::ensure_node_home(home)
            .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
        clear_prior_shutdown_proof(home)?;
        let (seed, fresh) = load_or_generate_seed_with_meta(home)?;
        if fresh {
            match bip39::Mnemonic::from_entropy(seed.as_ref()) {
                Ok(m) => {
                    // The words stay in the core. An embedded host can read them
                    // until the person confirms, and this line still does not log them.
                    #[cfg(feature = "embedded")]
                    recovery::note_unconfirmed(home);
                    recovery::emit_fresh_recovery_phrase(&m.to_string());
                }
                Err(e) => tracing::warn!(error = %e, "BIP39 phrase could not be encoded"),
            }
        }
        let keypair = Arc::new(
            Ed25519KeyPair::from_secret_key(seed.as_ref())
                .map_err(|e| format!("identity keyfile is not a valid Ed25519 seed: {e}"))?,
        );
        // The spool of accepted writes is the upload queue of a database. The default
        // database captures every write exactly when something sends the spool: the home has
        // a relay to sync with, the store already has a spool (the open looks), or the home
        // is a restore, which syncs from its first turn.
        let sent = signed_restore || crate::cloud::relay_base_url(home).is_some();
        let owned = owned::Tables::open(home, &seed)?;
        // Every database the registry names opens here, with the one open, before anything
        // is served. One that does not open stays in the table with its cause: the node
        // starts and serves the others.
        let listed = databases::entries(home, &owned, sent);
        let databases = databases::Table::new(owned.default_id(), None);
        for (id, entry) in listed {
            let replacing = crate::snapshot_move::has_replacing_mark(home, &id);
            let opened = match entry {
                // This node did not learn the birth of the database yet: its store opens in
                // the turn that learns it.
                Ok(entry) if !entry.holds_birth(home) => {
                    databases.wait(entry, databases::NOT_ASKED);
                    continue;
                }
                Ok(entry) => {
                    let moved_snapshot = replacing
                        && (crate::snapshot_move::is_moving(&entry.folder)
                            || !crate::snapshot_move::staging_of(&entry.folder).exists());
                    databases::open(home, &keypair, entry, signed_restore || moved_snapshot)
                        .await
                        .map_err(|error| error.at_start(home))
                }
                Err(cause) => Err(cause),
            };
            match opened {
                Ok(database) => {
                    if replacing {
                        databases.hold(&id);
                    }
                    databases.insert(database);
                }
                // Another process holds the store, so another node runs on this home.
                Err(cause) if cause.contains(HELD_BY_ANOTHER) => return Err(cause),
                Err(cause) => {
                    tracing::warn!(target: "lastdbd::boot", %id, error = %cause, "a database did not open; the node starts without it");
                    databases.fail(&id, cause);
                }
            }
        }
        let user_hash = user_hash_from_pubkey(&keypair.public_key_base64())?;
        let cloud_sync = cloud_sync::CloudSyncTracker::from_boot(home, owned.default_id());
        if databases.unavailable().is_empty() {
            let _ = std::fs::remove_file(home.join(recovery::LAST_BOOT_ERROR_FILE));
        }
        tracing::info!(target: "lastdbd::boot", "minimal host booted");
        Ok(Self {
            home: home.to_path_buf(),
            process_start_ts: crate::soft_restart::process_start_ts(fold_db::clock::unix_secs()),
            databases,
            keypair,
            user_hash,
            #[cfg(not(any(feature = "embedded", target_os = "ios")))]
            uds_workers: OnceLock::new(),
            #[cfg(not(any(feature = "embedded", target_os = "ios")))]
            app_uds_workers: OnceLock::new(),
            cloud_sync,
            owned,
            app_grants: app_grants::AppGrants::open(home),
            ops: ops::Ops::default(),
        })
    }

    /// True when any open owned database (`KeySource::SeedAndId`) is running without write capture.
    pub(crate) fn has_open_uncaptured_owned(&self) -> bool {
        self.databases.all().into_iter().any(|db| {
            matches!(db.keys, databases::KeySource::SeedAndId)
                && !db.store.db_ops().native_runtime().captures_accepted()
        })
    }

    pub fn public_key(&self) -> String {
        self.keypair.public_key_base64()
    }

    /// The store of the database a request reaches when it names none. `Err` when that
    /// database is not open on this node.
    pub fn default_store(&self) -> Result<Arc<FoldDB>, databases::Unavailable> {
        self.databases
            .default()
            .map(|database| Arc::clone(&database.store))
    }

    /// Open the database of `entry` with the one open, and add it to the table. A request
    /// that makes or accepts a database calls it. One that is already open stays.
    pub(crate) async fn install(&self, entry: databases::Entry) -> Result<(), String> {
        self.install_inner(entry, false).await
    }

    /// Open a database whose files were just installed from a relay snapshot, skipping
    /// pre-capture first-snapshot staging (`restore = true`).
    pub(crate) async fn install_restored(&self, entry: databases::Entry) -> Result<(), String> {
        self.install_inner(entry, true).await
    }

    async fn install_inner(&self, entry: databases::Entry, restore: bool) -> Result<(), String> {
        if self.databases.get(&entry.id).is_some() {
            return Ok(());
        }
        let database = databases::open(&self.home, &self.keypair, entry, restore)
            .await
            .map_err(databases::OpenError::text)?;
        self.databases.insert(database);
        Ok(())
    }

    /// How many databases are open, and each one whose store did not open.
    pub fn database_counts(&self) -> (usize, Vec<databases::Unavailable>) {
        (self.databases.all().len(), self.databases.unavailable())
    }

    /// Every database of the table, the default one first: its id, whether a request that
    /// names no database reaches it, its state (`open`, `waiting` or `unavailable`), and the
    /// head and the acknowledged position of its spool when it is open. An open database
    /// also has the report of its spool, its commit log and whether its store asks for a
    /// recovery: what `spool` and `commit_log` of the status say of the default database.
    pub fn database_rows(&self) -> Vec<serde_json::Value> {
        let default_id = self.owned.default_id();
        let mut rows: Vec<(String, serde_json::Value)> = Vec::new();
        for database in self.databases.all() {
            let runtime = database.store.db_ops().native_runtime();
            let status = runtime.accepted_status();
            let row = serde_json::json!({
                "state": "open", "spool_head": status.head, "spool_acked": status.acked,
                "spool": runtime.accepted_report(),
                "commit_log": runtime.commit_log_stats(),
                "requires_recovery": runtime.requires_recovery(),
            });
            rows.push((database.id.clone(), row));
        }
        for (state, list) in [
            ("waiting", self.databases.waiting()),
            ("unavailable", self.databases.unavailable()),
        ] {
            for database in list {
                rows.push((database.id, serde_json::json!({ "state": state })));
            }
        }
        rows.sort_by_key(|(id, _)| (id != default_id, id.clone()));
        rows.into_iter()
            .map(|(id, mut row)| {
                row["default"] = serde_json::json!(id == default_id);
                row["id"] = serde_json::json!(id);
                row
            })
            .collect()
    }

    /// The acknowledged position of the spool of every open database, by id.
    pub(crate) fn spool_acked(&self) -> std::collections::HashMap<String, u64> {
        let open = self.databases.all();
        open.iter()
            .map(|database| {
                let status = database.store.db_ops().native_runtime().accepted_status();
                (database.id.clone(), status.acked)
            })
            .collect()
    }

    /// Each database that waits for its birth, with the cause: its store is not open yet.
    pub fn waiting_databases(&self) -> Vec<databases::Unavailable> {
        self.databases.waiting()
    }

    /// The folder of every store this host holds open.
    pub fn store_folders(&self) -> Vec<PathBuf> {
        let open = self.databases.all();
        open.iter()
            .filter_map(|database| database.store.folder())
            .collect()
    }

    /// Close every database of the host: each store flushes.
    pub async fn shutdown_databases(&self) -> Result<(), String> {
        self.databases.shutdown().await
    }
}

pub(crate) fn has_cloud_credentials(home: &Path) -> bool {
    match crate::cloud::load_saved_credentials(home) {
        Ok(saved) => saved.is_some(),
        Err(error) => {
            tracing::warn!(%error, "personal database stays local until cloud credentials load");
            false
        }
    }
}

/// Load the node seed, or create `identity.key` on an empty home.
///
/// The seed stays in that file. The only sanctioned copy that leaves the device
/// is [`crate::pairing`], sealed to a one-time key. Pairing does not add a
/// revocation command: publisher, developer, and app keys still revoke through
/// `lastdb app revoke`, `lastdb app publish-key revoke`, and
/// `lastdb cloud developer-key revoke`.
fn load_or_generate_seed_with_meta(home: &Path) -> Result<(Zeroizing<[u8; 32]>, bool), String> {
    if let Some(seed) = crate::offline_home::read_home_identity_seed(home)? {
        return Ok((seed, false));
    }
    let pair =
        Ed25519KeyPair::generate().map_err(|e| format!("identity generation failed: {e}"))?;
    let seed = Zeroizing::new(pair.secret_key_bytes());
    std::fs::create_dir_all(home)
        .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
    let key_path = home.join(IDENTITY_KEY_FILE);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    opts.open(&key_path)
        .and_then(|mut f| f.write_all(seed.as_ref()).and_then(|()| f.sync_all()))
        .map_err(|e| format!("failed to write {}: {e}", key_path.display()))?;
    Ok((seed, true))
}

fn configured_home() -> Result<Option<PathBuf>, String> {
    use crate::profile::paths;
    let path = if let Some(p) = std::env::var_os("LASTDBD_SERVICE_HOME_CONFIG") {
        PathBuf::from(p)
    } else {
        let sub = if cfg!(target_os = "macos") {
            "Library/Application Support/LastDB/lastdbd-service-home"
        } else {
            ".config/lastdb/lastdbd-service-home"
        };
        let h = std::env::var_os("HOME")
            .ok_or("Cannot locate lastdb admin service-home config: HOME is not set")?;
        PathBuf::from(h).join(sub)
    };
    let raw = match std::fs::read_to_string(&path) {
        Ok(r) if r.trim().is_empty() => return Ok(None),
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(format!(
                "Failed to read lastdb admin service-home config {}: {e}",
                path.display()
            ));
        }
    };
    let home = paths::expand_tilde_path(raw.trim())?;
    if !home.is_absolute() {
        return Err(format!(
            "lastdbd service home must be absolute after ~ expansion (got {})",
            home.display()
        ));
    }
    let primary = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(paths::LASTDB_DIR));
    if let Some(p) = primary.filter(|p| p.is_dir()) {
        let canon = std::fs::canonicalize(&p).unwrap_or(p);
        if std::fs::canonicalize(&home).unwrap_or_else(|_| home.clone()) == canon {
            return Err(format!(
                "Refusing to configure lastdbd service home as the primary live database home {}. Choose a separate directory for a second node.",
                canon.display()
            ));
        }
    }
    Ok(Some(home))
}

pub fn resolve_home(data_dir: Option<PathBuf>) -> Result<PathBuf, String> {
    match data_dir {
        Some(dir) => crate::profile::paths::expand_tilde_path(dir),
        None if std::env::var_os(crate::profile::paths::LASTDB_HOME_ENV).is_some() => {
            crate::profile::paths::folddb_home()
        }
        None => configured_home()?.map_or_else(crate::profile::paths::folddb_home, Ok),
    }
}
