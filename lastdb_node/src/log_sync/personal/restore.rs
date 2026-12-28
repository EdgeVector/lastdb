//! Restore databases of this node into a staged home, by id.
//!
//! One call restores the default database and the databases it names. Each goes through the same
//! steps, the default one included: the newest snapshot of the database is installed
//! (`snapshot_restore`, creation read from the relay and verified), the registry of the staged home gets a row for it, the one open opens
//! its store, the store takes its own author stream and reads every stream after the snapshot
//! (all of them when the relay holds no snapshot). The recovery phrase is the only input. It
//! gives the node key, and from the node key and the id it gives the read key of each database
//! this node made, so the relay's copy opens with no other secret.
//!
//! A database that this node received from another node has a read key that its link gave. The
//! phrase does not derive it, the relay holds no database of that id under this node's key, and
//! a restore of it ends with the refusal below. How a node gets that key back after it loses
//! its home is not decided yet.

use std::path::Path;
use std::sync::Arc;

use mutation_log::DatabaseId;

use super::snapshot_restore::{adopt, install_newest_snapshot, SnapshotBase};
use super::{cited, incoming, is_unborn_403, turn, Ctx, SyncDatabase};
use crate::host::databases::{self, Database};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// What a restore found in one database.
pub struct RestoreReport {
    /// The id of the database.
    pub database_id: String,
    /// Entries applied to the restored home.
    pub replayed: u64,
    /// The highest sequence number among them.
    pub through: u64,
    /// Device streams that were read, not counting the stream of the creation.
    pub devices: usize,
    /// The snapshot that was installed, when the relay held one.
    pub snapshot: Option<SnapshotBase>,
}

/// Only the tail reader can request another attempt. A plain 410, a missing
/// attachment, or a failed snapshot download never gets here.
struct CoveredGap {
    database: String,
    creation: String,
    stream: String,
    through: u64,
    selected: Vec<(String, u64)>,
}

impl CoveredGap {
    fn check(&self, reports: &[RestoreReport]) -> Result<(), String> {
        for (id, floor) in &self.selected {
            let Some(report) = reports.iter().find(|report| report.database_id == *id) else {
                return Err(format!("database {id} disappeared during restore"));
            };
            let base = report.snapshot.as_ref();
            if base.map_or(0, |snapshot| snapshot.seq) < *floor {
                return Err(format!(
                    "the snapshot of database {id} moved back during restore"
                ));
            }
            if id == &self.database
                && !base.is_some_and(|snapshot| {
                    snapshot.seq > *floor
                        && snapshot.creation_entry_id() == self.creation
                        && snapshot
                            .through_of(&self.stream)
                            .is_some_and(|seq| seq >= self.through)
                })
            {
                return Err(format!(
                    "no newer snapshot covers the missing log of database {id}"
                ));
            }
        }
        Ok(())
    }
}

impl RestoreReport {
    /// CLI-only staging. Reuse the same device after a concurrent trim, but
    /// never reopen the partial store. Only the caller publishes a complete home.
    #[doc(hidden)]
    pub async fn restore_staged<S: AsRef<Path>>(
        seed: &[u8; 32],
        relay_url: &str,
        ids: &[String],
        create: impl Fn() -> Result<S, String>,
    ) -> Result<(S, Vec<Self>), String> {
        let staged = create()?;
        require_fresh(staged.as_ref())?;
        let device = crate::device_identity::device_id(staged.as_ref())?;
        let mut retry = None;
        let result = restore_attempt(staged.as_ref(), seed, relay_url, ids, &mut retry).await;
        let Some(gap) = retry else {
            return result.map(|reports| (staged, reports));
        };
        let path = staged.as_ref().to_owned();
        drop(staged);
        if path.try_exists().unwrap_or(true) {
            return Err("cannot remove the interrupted restore home".into());
        }
        let fresh = create()?;
        require_fresh(fresh.as_ref())?;
        let sync = fresh.as_ref().join(disk_format::layout::LOG_SYNC_DIR);
        if sync.try_exists().unwrap_or(true) {
            return Err("restore needs a new device directory".into());
        }
        crate::profile::private_fs::write_private(
            &sync.join(disk_format::layout::LOG_SYNC_DEVICE_FILE),
            format!("{device}\n").as_bytes(),
        )
        .map_err(|_| "cannot preserve the restore device")?;
        let reports = restore_databases(fresh.as_ref(), seed, relay_url, ids).await?;
        gap.check(&reports)?;
        Ok((fresh, reports))
    }
}

/// Why a restore found no database of this id.
fn none_held(id: &str) -> String {
    format!(
        "the relay holds no database {id} for this recovery phrase. A database that another node \
         shared with this one needs the read key its link gave; the phrase does not derive it"
    )
}

/// The ids to restore: the default database, which a home always has, and then the ones named.
/// Each is a database id, and none repeats.
fn named(ids: &[String], default_id: &str) -> Result<Vec<String>, String> {
    let mut found = vec![default_id.to_owned()];
    for id in ids {
        DatabaseId::from_hex(id).map_err(|_| format!("{id} is not a 64-hex database id"))?;
        if !found.contains(id) {
            found.push(id.clone());
        }
    }
    Ok(found)
}

/// Refuse a home that holds a registry or a store: a restore goes into a home that holds only
/// the identity key.
pub(super) fn require_fresh(home: &Path) -> Result<(), String> {
    let databases = home.join(disk_format::layout::DATABASES_DIR);
    let held = match std::fs::read_dir(&databases) {
        Ok(entries) => {
            databases.join(disk_format::layout::REGISTRY_FILE).exists()
                || entries.flatten().any(|entry| {
                    entry
                        .path()
                        .join(disk_format::layout::DATABASE_DATA_DIR)
                        .exists()
                })
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(format!("cannot read {}: {error}", databases.display())),
    };
    if held {
        return Err(
            "a restore needs a fresh home: this one already holds a database registry or a store"
                .into(),
        );
    }
    Ok(())
}

/// Rebuild the default database of the node with `seed`, and the databases `ids` besides it, in
/// the staged home `home`, from the relay. A home always has a default database, the one the
/// phrase names, so it is always restored.
///
/// `home` is a fresh home that holds the identity key and nothing else. Each database keeps
/// the device id that this call makes for the home, and signs on that stream from then on.
/// When the relay holds a snapshot of a database, its files are installed first and the store
/// reads each stream after the snapshot's position; with none it reads every stream from the
/// first entry.
pub async fn restore_databases(
    home: &Path,
    seed: &[u8; 32],
    relay_url: &str,
    ids: &[String],
) -> Result<Vec<RestoreReport>, String> {
    restore_attempt(home, seed, relay_url, ids, &mut None).await
}

async fn restore_attempt(
    home: &Path,
    seed: &[u8; 32],
    relay_url: &str,
    ids: &[String],
    retry: &mut Option<CoveredGap>,
) -> Result<Vec<RestoreReport>, String> {
    require_fresh(home)?;
    let default = crate::personal_identity::database_id(seed);
    let mut inventory = super::recovery_inventory::Inventory::new();
    // Explicit IDs retain their selective restore semantics, including recovery
    // from a legacy manifest or a partially unavailable set of backups.
    let directory = if ids.is_empty() {
        super::account::discover(relay_url, seed).await?
    } else {
        None
    };
    let selection = ids.is_empty().then_some(&mut inventory);
    let absent = directory.as_ref().is_some_and(|listed| !listed.personal);
    // A permanent refusal must never trigger a new birth. An explicitly
    // requested sibling is still recoverable after retiring Personal.
    let allow_retired = if let Some(listed) = &directory {
        absent && !listed.siblings.is_empty()
    } else {
        !ids.is_empty() && !ids.contains(&default)
    };
    let (first, retired) =
        match install_newest_snapshot(home, seed, relay_url, &default, selection).await {
            Err(e) if allow_retired && super::is_retired(&e) => (None, true),
            result => (result?, false),
        };
    if let Some(listed) = directory {
        let mut rows = listed.siblings;
        // Legacy names survive the transition. A deleted id in an old personal
        // snapshot must never resurrect a retired database.
        for (id, label) in &mut rows {
            if let Some(old) = inventory.get(id) {
                label.clone_from(old);
            }
        }
        super::recovery_inventory::disambiguate(&mut rows, &default);
        inventory = rows;
    }
    let mut ids = named(ids, &default)?;
    ids.extend(inventory.keys().cloned());
    let mut bases = vec![first];
    for id in ids.iter().skip(1) {
        bases.push(install_newest_snapshot(home, seed, relay_url, id, None).await?);
    }
    crate::host::owned::register_for_restore(home, seed, &ids, &inventory)?;
    let host = Host::boot_for_restore(home).await?;
    let restored = restore_each(&host, relay_url, &ids, bases, absent, retired, retry).await;
    let closed = host.shutdown_databases().await;
    if closed.is_err() {
        *retry = None;
    }
    let reports = restored?;
    closed?;
    Ok(reports)
}

async fn restore_each(
    host: &Host,
    relay_url: &str,
    ids: &[String],
    bases: Vec<Option<SnapshotBase>>,
    personal_absent: bool,
    personal_retired: bool,
    retry: &mut Option<CoveredGap>,
) -> Result<Vec<RestoreReport>, String> {
    let mut reports = Vec::with_capacity(ids.len());
    let mut selected = ids
        .iter()
        .zip(&bases)
        .map(|(id, base)| (id.clone(), base.as_ref().map_or(0, |snapshot| snapshot.seq)))
        .collect::<Vec<_>>();
    for (id, base) in ids.iter().zip(bases) {
        if personal_retired && id == host.owned.default_id() {
            selected.retain(|(name, _)| name != id);
            continue;
        }
        let database = opened(host, id).await?;
        // The owner may have retired the personal cloud copy while keeping
        // siblings. Leave the local default empty and report only recovered IDs.
        let default =
            personal_absent && id == host.owned.default_id() && ids.len() > 1 && base.is_none();
        match restore_one(host, relay_url, &database, base, retry).await {
            Err(error) if default && error == none_held(id) => {
                selected.retain(|(name, _)| name != id);
                tracing::warn!("personal backup absent, restoring owned databases without it");
            }
            Err(error) => {
                if let Some(gap) = retry {
                    gap.selected = selected;
                }
                return Err(error);
            }
            Ok(report) => reports.push(report),
        }
    }
    Ok(reports)
}

/// The open database `id`. A store that was installed from a snapshot opened with the node.
/// One with no snapshot opens here, empty.
pub(super) async fn opened(host: &Host, id: &str) -> Result<Arc<Database>, String> {
    if let Some(database) = host.databases.get(id) {
        return Ok(database);
    }
    let row = host
        .owned
        .row_of(id)
        .ok_or_else(|| format!("database {id} is not registered"))?;
    let default = id == host.owned.default_id();
    let entry = databases::Entry::of_registry(&host.home, &row, default, true, true)?;
    host.install(entry).await?;
    host.databases
        .get(id)
        .ok_or_else(|| format!("database {id} did not open"))
}

/// The steps of an ordinary sync turn that read, for one open database: learn its creation, keep
/// it in the store, adopt the installed snapshot, read every stream. A deferred member-file replay
/// leaves a fresh restore incomplete, so its staged home is not published.
async fn restore_one(
    host: &Host,
    relay_url: &str,
    database: &Database,
    base: Option<SnapshotBase>,
    retry: &mut Option<CoveredGap>,
) -> Result<RestoreReport, String> {
    let client = RelayClient::for_host(host, relay_url)?;
    let creation = turn::creation_of(host, &client, database)
        .await?
        .ok_or_else(|| none_held(&database.id))?;
    // The snapshot was verified and installed under the creation the relay gave. The database runs
    // with the creation `creation_of` found. They must be one creation, or the sync would read other streams.
    if let Some(base) = &base {
        let running = creation.id().to_hex();
        if running != base.creation_entry_id() {
            return Err(format!(
                "the snapshot of database {} was installed under a creation that is not the one this node runs the database with",
                database.id
            ));
        }
    }
    let target = Arc::new(SyncDatabase::of(host, database, creation.clone())?);
    let ctx = Ctx { host, target };
    if let Some(base) = &base {
        adopt(&ctx, base, None).await?;
    }
    cited::keep_creation(&database.store, &creation).await?;
    let mut gap = None;
    let (_, applied) = match incoming::receive_for_restore(&ctx, &client, &mut gap).await {
        Ok(received) => received,
        Err(error) if unpublished_default(host, database, base.is_none(), &error.message) => {
            return Ok(empty_report(&database.id));
        }
        Err(error) if error.is_unborn_403() => return Err(none_held(&database.id)),
        Err(error) => return Err(error.into()),
    };
    let applied = applied.inspect_err(|_| {
        if let Some((stream, through)) = gap {
            *retry = Some(CoveredGap {
                database: database.id.clone(),
                creation: creation.id().to_hex(),
                stream,
                through,
                selected: Vec::new(),
            });
        }
    })?;
    Ok(RestoreReport {
        database_id: database.id.clone(),
        replayed: applied.entries,
        through: applied.through,
        devices: applied.streams,
        snapshot: base,
    })
}

/// The default database was never published. An embedded restore still opens
/// the empty one the phrase names. The shipping daemon keeps the refusal.
fn unpublished_default(host: &Host, database: &Database, no_snapshot: bool, error: &str) -> bool {
    no_snapshot && is_unborn_403(error) && fresh_default(host, database)
}

#[cfg(feature = "embedded")]
fn fresh_default(host: &Host, database: &Database) -> bool {
    if !matches!(database.keys, databases::KeySource::SeedAndId) {
        return false;
    }
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    crate::personal_identity::database_id(&seed) == database.id
}

#[cfg(not(feature = "embedded"))]
fn fresh_default(_host: &Host, _database: &Database) -> bool {
    false
}

fn empty_report(database_id: &str) -> RestoreReport {
    RestoreReport {
        database_id: database_id.to_owned(),
        replayed: 0,
        through: 0,
        devices: 0,
        snapshot: None,
    }
}
