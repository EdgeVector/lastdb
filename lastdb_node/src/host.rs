//! Minimal-host boot, shutdown flush proof, identity keyfile, E2E keys, and `FoldDB` construction.

use std::collections::HashMap;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use fold_db::storage::config::DatabaseConfig;
use zeroize::Zeroizing;

pub use crate::profile::{user_hash_from_pubkey, IDENTITY_KEY_FILE};

pub(crate) mod app_grants;
pub(crate) mod cloud_sync;
mod logging;
pub(crate) mod ops;
pub(crate) mod owned;
mod recovery;
pub use logging::init_daemon_logging;

const SHUTDOWN_FLUSH_READY_FILE: &str = ".shutdown_flush_ready";

pub fn write_shutdown_flush_receipt(home: &Path, pid: u32, start_ts: u64) -> std::io::Result<()> {
    if pid == 0 || start_ts == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid shutdown flush receipt",
        ));
    }
    let tmp = home.join(format!(
        ".shutdown_flush_ready.tmp.{pid}.{}",
        fold_db::clock::unix_nanos_wide()
    ));
    let bytes = serde_json::to_vec(&serde_json::json!({
        "version": 1u32, "pid": pid, "start_ts": start_ts, "flush_ok": true,
    }))
    .map_err(std::io::Error::other)?;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;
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
    pub db: Arc<FoldDB>,
    pub keypair: Arc<Ed25519KeyPair>,
    pub user_hash: String,
    pub uds_workers: OnceLock<crate::lastdb_uds::UdsWorkerPool>,
    /// The app socket's pool. `/api/status` reports it beside [`Self::uds_workers`].
    pub app_uds_workers: OnceLock<crate::lastdb_uds::UdsWorkerPool>,
    pub(crate) cloud_sync: cloud_sync::CloudSyncTracker,
    pub(crate) owned: owned::Tables,
    pub(crate) received: tokio::sync::Mutex<HashMap<String, Arc<FoldDB>>>,
    pub(crate) app_grants: app_grants::AppGrants,
    pub(crate) ops: ops::Ops,
}

impl Host {
    pub async fn boot(home: &Path) -> Result<Self, String> {
        Self::boot_inner(home, false).await
    }

    /// Boot a fresh, isolated signed-restore home. Record replay uses the
    /// accepted spool's replay scope, and later local writes can be captured.
    #[doc(hidden)]
    pub async fn boot_for_signed_restore(home: &Path) -> Result<Self, String> {
        if home.join("data").exists() {
            return Err("signed restore capture requires a fresh staged home".to_owned());
        }
        Self::boot_inner(home, true).await
    }

    /// Boot a staged home whose database files are the installed files of a
    /// snapshot. It captures writes like [`Self::boot_for_signed_restore`]. The
    /// caller gives the store its own author stream before anything is written.
    #[doc(hidden)]
    pub async fn boot_for_snapshot_restore(home: &Path) -> Result<Self, String> {
        let marker = home
            .join("data")
            .join(fold_db::storage::disk_pack::NODE_MARKER);
        if !marker.is_file() {
            return Err("a snapshot restore needs the installed database files".to_owned());
        }
        Self::boot_inner(home, true).await
    }

    async fn boot_inner(home: &Path, signed_restore: bool) -> Result<Self, String> {
        recovery::ensure_node_home(home)
            .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
        clear_prior_shutdown_proof(home)?;
        let data_dir = home.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| format!("failed to create data dir {}: {e}", data_dir.display()))?;
        // A snapshot installed for this store moves in before the store opens.
        crate::snapshot_move::move_in(&data_dir)?;
        let existing = data_dir
            .join(fold_db::storage::disk_pack::NODE_MARKER)
            .is_file();
        let (seed, fresh) = load_or_generate_seed_with_meta(home)?;
        if fresh {
            match bip39::Mnemonic::from_entropy(seed.as_ref()) {
                Ok(m) => recovery::emit_fresh_recovery_phrase(&m.to_string()),
                Err(e) => tracing::warn!(error = %e, "BIP39 phrase could not be encoded"),
            }
        }
        let keypair = Arc::new(
            Ed25519KeyPair::from_secret_key(seed.as_ref())
                .map_err(|e| format!("identity keyfile is not a valid Ed25519 seed: {e}"))?,
        );
        let e2e_keys = E2eKeys::from_ed25519_seed(&seed)
            .map_err(|e| format!("E2E key derivation failed: {e}"))?;
        let has_spool = !signed_restore
            && fold_db::storage::disk_backup::accepted::has_spool(&data_dir)
                .map_err(|e| recovery::map_and_record_boot_error(home, existing, e))?;
        // The spool of accepted writes is the upload queue of the personal
        // database. A home captures every write exactly when something sends the
        // spool: it has a relay to sync with, it already has a spool (a capture
        // that began cannot stop without a gap), or it is a restore, which syncs
        // from its first turn. A home with none of these captures nothing, so no
        // spool fills that no code drains.
        let syncs = !signed_restore && crate::cloud::relay_base_url(home).is_some();
        let capture_accepted = signed_restore || has_spool || syncs;
        // Each captured write is signed, when it commits, as the next entry of this device's
        // stream of the personal database. The store gets the author that seals and signs it.
        let capture_author = if capture_accepted {
            let author = crate::database_author::DatabaseAuthor::of_home(home, &seed)?;
            Some(Arc::new(author)
                as Arc<
                    dyn fold_db::storage::disk_backup::accepted::CaptureAuthor,
                >)
        } else {
            None
        };
        let opts = fold_db::fold_db_core::factory::FoldDbOptions {
            capture_accepted,
            capture_author,
        };
        let db = fold_db::fold_db_core::factory::create_fold_db_with_options(
            &DatabaseConfig::local(data_dir),
            &e2e_keys,
            &keypair,
            opts,
        )
        .await
        .map_err(|e| recovery::map_and_record_boot_error(home, existing, e))?;
        // A home that held data before it began to capture writes keeps the files as they are
        // now, as the cut of its first snapshot, before any write is accepted. It does nothing
        // for any other home. The node refuses to start when it cannot keep the cut, because a
        // capture that began without it would leave that data out of the signed log.
        if existing && !signed_restore {
            db.db_ops()
                .begin_first_snapshot()
                .await
                .map_err(|e| format!("cannot keep the first snapshot of this home: {e}"))?;
        }
        let owned = owned::Tables::open(home, Arc::clone(&keypair)).await?;
        let user_hash = user_hash_from_pubkey(&keypair.public_key_base64())?;
        let cloud_sync = cloud_sync::CloudSyncTracker::from_boot(
            home,
            db.db_ops().native_runtime().captures_accepted(),
        );
        let _ = std::fs::remove_file(home.join(recovery::LAST_BOOT_ERROR_FILE));
        tracing::info!(target: "lastdbd::boot", "minimal host booted");
        Ok(Self {
            home: home.to_path_buf(),
            process_start_ts: crate::soft_restart::process_start_ts(fold_db::clock::unix_secs()),
            db,
            keypair,
            user_hash,
            uds_workers: OnceLock::new(),
            app_uds_workers: OnceLock::new(),
            cloud_sync,
            owned,
            received: tokio::sync::Mutex::new(HashMap::new()),
            app_grants: app_grants::AppGrants::open(&home.join("data")),
            ops: ops::Ops::default(),
        })
    }

    pub fn public_key(&self) -> String {
        self.keypair.public_key_base64()
    }

    /// The folder of every store this host holds open: the personal store, each owned store
    /// and each received store that was opened.
    pub async fn store_folders(&self) -> Vec<PathBuf> {
        let mut stores = vec![Arc::clone(&self.db)];
        stores.extend(self.owned.open_stores());
        stores.extend(self.received.lock().await.values().cloned());
        stores.iter().filter_map(|store| store.folder()).collect()
    }

    /// Flush signed-log receiver stores before the owned sibling stores.
    pub async fn shutdown_received_databases(&self) -> Result<(), String> {
        let stores: Vec<Arc<FoldDB>> = {
            let mut open = self.received.lock().await;
            open.drain().map(|(_, store)| store).collect()
        };
        let mut failed = false;
        for store in stores {
            if store.shutdown().await.is_err() {
                failed = true;
            }
        }
        if failed {
            Err("received database shutdown flush failed".into())
        } else {
            Ok(())
        }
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
