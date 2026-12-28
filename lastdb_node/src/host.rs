//! Minimal-host boot, shutdown flush proof, identity keyfile, E2E keys, and `FoldDB` construction.

#[cfg(unix)]
use os_compat::unix::fs::OpenOptionsExt as _;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use zeroize::Zeroizing;

pub use crate::profile::{user_hash_from_pubkey, IDENTITY_KEY_FILE};

pub(crate) mod app_grants;
pub(crate) mod cloud_sync;
pub(crate) mod databases;
pub(crate) mod identity_file;
mod logging;
pub(crate) mod ops;
pub(crate) mod owned;
pub(crate) mod recovery;
mod select;
mod stop;

pub use logging::init_daemon_logging;
pub use recovery::{lock_home, resolve_home, HomeLock};
pub(crate) use select::NoDatabase;
pub use stop::close_before_serving;
pub const R2_MODE: &str = "direct-r2-home.json";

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
        use os_compat::unix::fs::PermissionsExt as _;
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
    /// The app socket's pool. `/api/v2/status` reports it beside [`Self::uds_workers`].
    #[cfg(not(any(feature = "embedded", target_os = "ios")))]
    pub app_uds_workers: OnceLock<crate::lastdb_uds::UdsWorkerPool>,
    pub(crate) cloud_sync: cloud_sync::CloudSyncTracker,
    pub(crate) owned: owned::Tables,
    pub(crate) app_grants: app_grants::AppGrants,
    pub(crate) ops: ops::Ops,
    pub(crate) relay_url_override: Option<String>,
    pub(crate) direct_r2: bool,
}

/// Whether this is a Direct Sync home. Such a home takes an explicit relay URL only when it
/// is the cloud API of its environment.
/// Whether `home` holds the marker of Direct Sync.
fn marked_direct(home: &Path) -> bool {
    !matches!(home.join(R2_MODE).symlink_metadata(), Err(e) if e.kind()==std::io::ErrorKind::NotFound)
}

fn direct_mode(home: &Path, signed_restore: bool, relay: Option<&str>) -> Result<bool, String> {
    let selected = marked_direct(home);
    let foreign = relay.is_some_and(|url| !crate::profile::endpoints::is_own_cloud_api(url));
    if selected && (foreign || signed_restore) {
        return Err("this home requires direct R2 sync".into());
    }
    Ok(selected)
}

impl Host {
    pub async fn boot(home: &Path) -> Result<Self, String> {
        Self::boot_inner(home, false, None, None).await
    }

    /// Boot with an explicit per-host relay URL override instead of `LASTDB_RELAY_URL`.
    pub async fn boot_with_relay(home: &Path, relay_url: Option<String>) -> Result<Self, String> {
        Self::boot_inner(home, false, None, relay_url).await
    }

    /// Boot the staged home of a restore. The registry names the databases to restore, and
    /// each opens on the files installed for it, or empty. Every write is captured, and
    /// the home syncs from its first turn.
    #[doc(hidden)]
    pub async fn boot_for_restore(home: &Path) -> Result<Self, String> {
        Self::boot_inner(home, true, None, None).await
    }

    /// Boot with a seed the host already holds. Does not write `identity.key`.
    ///
    /// The embedded phone uses this. The shipping daemon calls [`Self::boot`].
    #[cfg(feature = "embedded")]
    pub async fn boot_with_seed(
        home: &Path,
        seed: Zeroizing<[u8; 32]>,
        relay_url: Option<String>,
    ) -> Result<Self, String> {
        Self::boot_inner(home, false, Some(seed), relay_url).await
    }

    async fn boot_inner(
        home: &Path,
        signed_restore: bool,
        provided: Option<Zeroizing<[u8; 32]>>,
        relay_url_override: Option<String>,
    ) -> Result<Self, String> {
        owned::preflight_home(home)?;
        let direct_r2 = direct_mode(home, signed_restore, relay_url_override.as_deref())?;
        // A Direct Sync home sends nothing to a relay log.
        let relay_url_override = relay_url_override.filter(|_| !direct_r2);
        recovery::ensure_node_home(home)
            .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
        clear_prior_shutdown_proof(home)?;
        let (seed, fresh) = identity_file::load(home, provided)?;
        if fresh {
            #[cfg(feature = "embedded")]
            recovery::note_unconfirmed(home);
            #[cfg(not(feature = "embedded"))]
            recovery::emit_fresh_recovery_phrase(&portable_formats::recovery::phrase(&seed));
        }
        let keypair = Arc::new(
            Ed25519KeyPair::from_secret_key(seed.as_ref())
                .map_err(|e| format!("identity keyfile is not a valid Ed25519 seed: {e}"))?,
        );
        // The spool of accepted writes is the upload queue of a database. The default
        // database captures every write exactly when something sends the spool: the home has
        // a relay to sync with, the store already has a spool (the open looks), or the home
        // is a restore, which syncs from its first turn.
        let has_relay =
            relay_url_override.is_some() || crate::cloud::relay_base_url(home).is_some();
        let sent = signed_restore || has_relay || (direct_r2 && cfg!(feature = "embedded"));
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
                // the turn that learns it. So does one that was changing to Direct Sync.
                Ok(entry)
                    if !entry.holds_creation(home) || (replacing && owned.has_direct_link(&id)) =>
                {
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
        let cloud_sync =
            cloud_sync::CloudSyncTracker::from_boot(home, owned.default_id(), has_relay);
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
            relay_url_override,
            direct_r2,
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
    pub fn database_rows(&self) -> Vec<lastdb_api::StatusDatabaseRow> {
        use lastdb_api::{
            ClosedDatabaseState, StatusClosedDatabaseRow, StatusCommitLog, StatusDatabaseRow,
            StatusOpenDatabaseRow, StatusSpool,
        };
        let default_id = self.owned.default_id();
        let mut rows: Vec<StatusDatabaseRow> = Vec::new();
        for database in self.databases.all() {
            let runtime = database.store.db_ops().native_runtime();
            let status = runtime.accepted_status();
            rows.push(StatusDatabaseRow::Open(StatusOpenDatabaseRow {
                state: lastdb_api::owner_status::DatabaseStateOpen,
                spool_head: status.head,
                spool_acked: status.acked,
                spool: runtime.accepted_report().map(|report| StatusSpool {
                    head: report.head,
                    acked: report.acked,
                    snapshot_required: report.snapshot_required,
                    gap: report.gap,
                    retained_bytes: report.retained_bytes,
                    uploaded_seq: report.uploaded_writer_seq,
                }),
                commit_log: runtime.commit_log_stats().map(|stats| StatusCommitLog {
                    flushes: stats.flushes,
                    mean_flush_micros: stats.mean_flush_micros,
                    total_flush_micros: stats.total_flush_micros,
                    slowest_flush_micros: stats.slowest_flush_micros,
                    memory_commits: stats.memory_commits,
                    memory_bytes: stats.memory_bytes,
                }),
                requires_recovery: runtime.requires_recovery(),
                default: database.id == default_id,
                id: database.id.clone(),
            }));
        }
        for (state, list) in [
            (ClosedDatabaseState::Waiting, self.databases.waiting()),
            (
                ClosedDatabaseState::Unavailable,
                self.databases.unavailable(),
            ),
        ] {
            for database in list {
                rows.push(StatusDatabaseRow::Closed(StatusClosedDatabaseRow {
                    state,
                    default: database.id == default_id,
                    id: database.id,
                }));
            }
        }
        rows.sort_by_key(|row| {
            let id = match row {
                StatusDatabaseRow::Open(open) => &open.id,
                StatusDatabaseRow::Closed(closed) => &closed.id,
            };
            (id != default_id, id.clone())
        });
        rows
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
