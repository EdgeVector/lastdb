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
//! its home is not decided yet (`docs/designs/one-database-type.md`, section 9).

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
    let restored = restore_each(&host, relay_url, &ids, bases, absent, retired).await;
    let closed = host.shutdown_databases().await;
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
) -> Result<Vec<RestoreReport>, String> {
    let mut reports = Vec::with_capacity(ids.len());
    for (id, base) in ids.iter().zip(bases) {
        if personal_retired && id == host.owned.default_id() {
            continue;
        }
        let database = opened(host, id).await?;
        // The owner may have retired the personal cloud copy while keeping
        // siblings. Leave the local default empty and report only recovered IDs.
        let default =
            personal_absent && id == host.owned.default_id() && ids.len() > 1 && base.is_none();
        match restore_one(host, relay_url, &database, base).await {
            Err(error) if default && error == none_held(id) => {
                tracing::warn!("personal backup absent, restoring owned databases without it");
            }
            result => reports.push(result?),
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
/// it in the store, adopt the installed snapshot, read every stream.
async fn restore_one(
    host: &Host,
    relay_url: &str,
    database: &Database,
    base: Option<SnapshotBase>,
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
    let (_, applied) = match incoming::receive(&ctx, &client, false).await {
        Ok(received) => received,
        Err(error) if unpublished_default(host, database, base.is_none(), &error) => {
            return Ok(empty_report(&database.id));
        }
        Err(error) if is_unborn_403(&error) => return Err(none_held(&database.id)),
        Err(error) => return Err(error),
    };
    let applied = applied?;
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
