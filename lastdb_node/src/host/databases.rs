//! The one table of the databases this node holds open, and the one function that opens one.
//!
//! Every database of the node is an entry of the table, under its id: the database the
//! recovery phrase names, each database of this node's registry, and each database it
//! received. The node opens every one of them with [`open`], when it starts and when a
//! request adds one, and closes them with one loop ([`Table::shutdown`]).
//!
//! An [`Entry`] is what the registries know of a database before it is open. It holds data
//! only: the folder of the store, where its keys come from, and whether the store captures
//! its writes. No step of the open is chosen by the kind of the database.
//!
//! A request that names no database reaches the table's default id. That id is the one the
//! recovery phrase names. It is data: the table holds that database as it holds any other.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::factory::{create_fold_db_with_options, FoldDbOptions};
use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use fold_db::storage::config::DatabaseConfig;
use fold_db::storage::disk_backup::accepted::{self, CaptureAuthor};
use fold_db::storage::disk_pack::NODE_MARKER;
use mutation_log::NodeKey;
use zeroize::Zeroizing;

use super::owned;
use crate::database_author::DatabaseAuthor;

/// Where the keys of a store come from.
pub(crate) enum KeySource {
    /// The node seed alone.
    NodeSeed,
    /// The node seed and the id of the database.
    SeedAndId,
    /// The read key that a link gave, and the owner that the link names.
    Link {
        key: Zeroizing<[u8; 32]>,
        owner: NodeKey,
    },
}

/// Whether a store captures its writes for the signed log. A store that captures has an
/// author.
pub(crate) enum Captures {
    Always,
    Never,
    /// The store captures when something sends its spool (`sent`), or when it already has
    /// a spool: a capture that began cannot stop without a gap. A store with neither
    /// captures nothing, so no spool fills that no code drains.
    WhenSent {
        sent: bool,
    },
}

/// What the registries know of one database before its store is open.
pub(crate) struct Entry {
    pub(crate) id: String,
    /// The folder of the store.
    pub(crate) folder: PathBuf,
    pub(crate) keys: KeySource,
    pub(crate) captures: Captures,
    /// The folder may hold no store yet: the open makes an empty one.
    pub(crate) may_be_new: bool,
}

impl Entry {
    /// The entry of the database of the registry row `row`, which is not the default one.
    pub(crate) fn of_registry(home: &Path, row: &owned::Entry, may_be_new: bool) -> Self {
        Self {
            id: row.id.clone(),
            folder: owned::Tables::data_dir(home, &row.id),
            keys: KeySource::SeedAndId,
            // A local-only database is not on the signed log.
            captures: match row.kind {
                owned::Kind::Shareable => Captures::Always,
                owned::Kind::Personal => Captures::Never,
            },
            may_be_new,
        }
    }
}

/// One open database.
pub(crate) struct Database {
    pub(crate) id: String,
    pub(crate) store: Arc<FoldDB>,
}

/// Why a database did not open.
pub(crate) enum OpenError {
    /// The store was not reached.
    Before(String),
    /// The store did not open. `existing`: its folder held a store.
    Store { existing: bool, cause: String },
}

impl OpenError {
    /// The cause, as text.
    pub(crate) fn text(self) -> String {
        match self {
            Self::Before(cause) | Self::Store { cause, .. } => cause,
        }
    }
}

impl KeySource {
    fn content_keys(&self, node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
        match self {
            Self::NodeSeed => E2eKeys::from_ed25519_seed(node_seed)
                .map_err(|error| format!("E2E key derivation failed: {error}")),
            Self::SeedAndId => owned::content_keys(node_seed, id),
            Self::Link { key, .. } => E2eKeys::from_content_key(**key)
                .map_err(|_| "the read key of this database cannot be used".to_owned()),
        }
    }

    /// The author of the store: it seals with the read key of the database and signs with
    /// the node key.
    fn author(
        &self,
        home: &Path,
        node_seed: &[u8; 32],
        id: &str,
    ) -> Result<Arc<dyn CaptureAuthor>, String> {
        let author = match self {
            Self::NodeSeed => DatabaseAuthor::of_home(home, node_seed)?,
            Self::SeedAndId => {
                let read_key = owned::content_encryption_key(node_seed, id)?;
                DatabaseAuthor::of_owned(home, node_seed, id, read_key)?
            }
            Self::Link { key, owner } => {
                DatabaseAuthor::of_received(home, node_seed, id, key.clone(), *owner)?
            }
        };
        Ok(author as Arc<dyn CaptureAuthor>)
    }
}

/// Open the store of `entry`. Every database of the node opens here, at startup and when a
/// request adds it. `restore`: the home is being rebuilt from the relay.
///
/// The steps are the same for every database: a snapshot installed beside the store moves
/// in first (`crate::snapshot_move`); the keys and the author come from the key source; the
/// store opens; a store that held data before it began to capture keeps its files as the cut
/// of its first snapshot, before any write is accepted.
pub(crate) async fn open(
    home: &Path,
    signer: &Ed25519KeyPair,
    entry: Entry,
    restore: bool,
) -> Result<Arc<Database>, OpenError> {
    let Entry {
        id,
        folder,
        keys,
        captures,
        may_be_new,
    } = entry;
    crate::snapshot_move::move_in(&folder).map_err(OpenError::Before)?;
    let existing = folder.join(NODE_MARKER).is_file();
    if !may_be_new && !existing {
        return Err(OpenError::Before(format!(
            "the store of database {id} is missing"
        )));
    }
    let seed = Zeroizing::new(signer.secret_key_bytes());
    let content_keys = keys.content_keys(&seed, &id).map_err(OpenError::Before)?;
    let capture = match captures {
        Captures::Always => true,
        Captures::Never => false,
        Captures::WhenSent { sent } => {
            sent || accepted::has_spool(&folder).map_err(|error| OpenError::Store {
                existing,
                cause: error.to_string(),
            })?
        }
    };
    let capture_author = if capture {
        Some(keys.author(home, &seed, &id).map_err(OpenError::Before)?)
    } else {
        None
    };
    std::fs::create_dir_all(&folder).map_err(|error| {
        OpenError::Before(format!(
            "failed to create the folder of database {id}: {error}"
        ))
    })?;
    let store = create_fold_db_with_options(
        &DatabaseConfig::local(folder),
        &content_keys,
        signer,
        FoldDbOptions {
            capture_accepted: capture,
            capture_author,
        },
    )
    .await
    .map_err(|error| OpenError::Store {
        existing,
        cause: error.to_string(),
    })?;
    // The node refuses to serve a store when it cannot keep the cut, because a capture that
    // began without it would leave that data out of the signed log. The call does nothing
    // for a store that captured from its first write.
    if existing && !restore {
        store
            .db_ops()
            .begin_first_snapshot()
            .await
            .map_err(|error| {
                OpenError::Before(format!(
                    "cannot keep the first snapshot of this home: {error}"
                ))
            })?;
    }
    Ok(Arc::new(Database { id, store }))
}

/// The entry of each database the registries of `home` name, the default one first.
/// `default_sent`: something sends the spool of the default database.
pub(crate) fn entries(
    home: &Path,
    registry: &owned::Tables,
    default_sent: bool,
) -> Result<Vec<Entry>, String> {
    let unavailable = |_| "the database registry is unavailable".to_owned();
    let default = registry.owner().map_err(unavailable)?;
    let mut entries = vec![Entry {
        id: default.id,
        folder: home.join("data"),
        keys: KeySource::NodeSeed,
        captures: Captures::WhenSent { sent: default_sent },
        may_be_new: true,
    }];
    for row in registry.owned_entries().map_err(unavailable)? {
        entries.push(Entry::of_registry(home, &row, false));
    }
    let received = crate::registered_share::entries(home)
        .map_err(|error| format!("the received databases cannot be listed: {error}"))?;
    entries.extend(received);
    Ok(entries)
}

/// The open databases of the node, by id.
pub(crate) struct Table {
    default: Arc<Database>,
    rows: RwLock<HashMap<String, Arc<Database>>>,
}

impl Table {
    /// The table of `opened`. `default_id` names the database a request reaches when it
    /// names none.
    pub(crate) fn new(default_id: &str, opened: Vec<Arc<Database>>) -> Result<Self, String> {
        let rows: HashMap<String, Arc<Database>> = opened
            .into_iter()
            .map(|database| (database.id.clone(), database))
            .collect();
        let default = rows
            .get(default_id)
            .cloned()
            .ok_or("the default database of this home is not open")?;
        Ok(Self {
            default,
            rows: RwLock::new(rows),
        })
    }

    /// The database a request reaches when it names none.
    pub(crate) fn default(&self) -> &Arc<Database> {
        &self.default
    }

    /// The open database `id`.
    pub(crate) fn get(&self, id: &str) -> Option<Arc<Database>> {
        self.read().get(id).cloned()
    }

    /// Add a database that [`open`] opened. One that is already open under the id stays.
    pub(crate) fn insert(&self, database: Arc<Database>) {
        let mut rows = match self.rows.write() {
            Ok(rows) => rows,
            Err(poisoned) => poisoned.into_inner(),
        };
        rows.entry(database.id.clone()).or_insert(database);
    }

    /// Every open database, ordered by id, the default one last.
    pub(crate) fn all(&self) -> Vec<Arc<Database>> {
        let mut all: Vec<Arc<Database>> = self
            .read()
            .values()
            .filter(|database| database.id != self.default.id)
            .cloned()
            .collect();
        all.sort_by(|a, b| a.id.cmp(&b.id));
        all.push(Arc::clone(&self.default));
        all
    }

    /// Close every database: each store flushes. Every store is tried, and the errors are
    /// joined. The default database closes last, because the files of the node are in its
    /// folder.
    pub(crate) async fn shutdown(&self) -> Result<(), String> {
        let mut errors = Vec::new();
        for database in self.all() {
            if let Err(error) = database.store.shutdown().await {
                errors.push(format!("database {}: {error}", database.id));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, Arc<Database>>> {
        match self.rows.read() {
            Ok(rows) => rows,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}
