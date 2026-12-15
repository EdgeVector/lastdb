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

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::factory::{create_fold_db_with_options, FoldDbOptions};
use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use fold_db::storage::config::DatabaseConfig;
use fold_db::storage::disk_backup::accepted::{self, CaptureAuthor};
use fold_db::storage::disk_pack::LAYOUT_FILE;
use mutation_log::NodeKey;
use zeroize::Zeroizing;

use super::owned;
use crate::database_author::DatabaseAuthor;

mod table;
pub(crate) use table::Table;
pub use table::Unavailable;

/// Where the keys of a store come from.
#[derive(Clone)]
pub(crate) enum KeySource {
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
#[derive(Clone)]
pub(crate) enum Captures {
    Always,
    /// The store captures when something sends its spool (`sent`), or when it already has
    /// a spool: a capture that began cannot stop without a gap. A store with neither
    /// captures nothing, so no spool fills that no code drains.
    WhenSent {
        sent: bool,
    },
}

/// What the registries know of one database before its store is open.
#[derive(Clone)]
pub(crate) struct Entry {
    pub(crate) id: String,
    /// The folder of the store.
    pub(crate) folder: PathBuf,
    pub(crate) keys: KeySource,
    pub(crate) captures: Captures,
    /// The folder may hold no store yet: the open makes an empty one.
    pub(crate) may_be_new: bool,
    /// The birth comes from the node seed itself, with no `birth.json` file on disk.
    pub(crate) derived_birth: bool,
}

impl Entry {
    /// The entry of the database of the registry row `row`.
    pub(crate) fn of_registry(
        home: &Path,
        row: &owned::Entry,
        is_default: bool,
        cloud_sent: bool,
        may_be_new: bool,
    ) -> Result<Self, String> {
        match &row.read_key {
            owned::ReadKey::Derived => Ok(Self {
                id: row.id.clone(),
                folder: owned::Tables::data_dir(home, &row.id),
                keys: KeySource::SeedAndId,
                captures: Captures::WhenSent { sent: cloud_sent },
                may_be_new,
                derived_birth: is_default,
            }),
            owned::ReadKey::Given { key, owner, .. } => {
                let decoded_key = fold_db::hex::hex_decode_array::<32>(key)
                    .ok_or_else(|| format!("database {} has an invalid read key", row.id))?;
                let decoded_owner = NodeKey::from_hex(owner)
                    .map_err(|_| format!("database {} has an invalid owner", row.id))?;
                Ok(Self {
                    id: row.id.clone(),
                    folder: owned::Tables::data_dir(home, &row.id),
                    keys: KeySource::Link {
                        key: Zeroizing::new(decoded_key),
                        owner: decoded_owner,
                    },
                    captures: Captures::Always,
                    may_be_new,
                    derived_birth: false,
                })
            }
        }
    }
}

/// Why a database waits before this node asked the relay for its birth.
pub(crate) const NOT_ASKED: &str = "waiting for the relay: it was not asked for this database yet";

impl Entry {
    /// True when this node holds the birth of the database without the relay: the node seed
    /// gives it, this device minted it, or the store was opened, which happens after the
    /// birth is learned. A database whose birth is not held waits, and its store is not
    /// opened ([`Table::wait`]).
    pub(crate) fn holds_creation(&self, home: &Path) -> bool {
        let made_here = self.derived_birth
            || (matches!(self.keys, KeySource::SeedAndId)
                && matches!(crate::database_creation::load(home, &self.id), Ok(Some(_))));
        // A folder that cannot be looked at is not taken for a missing store: the open says
        // why it cannot be read.
        made_here || !matches!(self.folder.join(LAYOUT_FILE).try_exists(), Ok(false))
    }

    /// The node key of the owner of the database, in hex. `node`: the key of this node.
    pub(crate) fn owner_hex(&self, node: NodeKey) -> String {
        match &self.keys {
            KeySource::SeedAndId => node.to_hex(),
            KeySource::Link { owner, .. } => owner.to_hex(),
        }
    }
}

/// How long a local read makes a personal database active.
pub(crate) const READ_ACTIVITY_WINDOW: Duration = Duration::from_secs(30);
/// Minimum interval between read-triggered wakes on an active shared database.
pub(crate) const SHARED_READ_ACTIVITY_WINDOW: Duration = Duration::from_secs(2);

/// One open database.
pub(crate) struct Database {
    pub(crate) id: String,
    pub(crate) store: Arc<FoldDB>,
    last_read: Mutex<Option<Instant>>,
    shared: std::sync::atomic::AtomicBool,
    /// The folder of the store.
    pub(crate) folder: PathBuf,
    /// Where the keys of the store come from.
    pub(crate) keys: KeySource,
}

impl Database {
    /// Record a local read. The first read after a quiet period can wake sync.
    pub(crate) fn note_read(&self) -> bool {
        let mut last = self
            .last_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let window = if self.is_shared() {
            SHARED_READ_ACTIVITY_WINDOW
        } else {
            READ_ACTIVITY_WINDOW
        };
        last.replace(now)
            .is_none_or(|at| now.saturating_duration_since(at) >= window)
    }

    pub(crate) fn is_shared(&self) -> bool {
        self.shared.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn set_shared(&self, shared: bool) {
        self.shared
            .store(shared, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn last_read(&self) -> Option<Instant> {
        *self
            .last_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn read_active(&self, now: Instant) -> bool {
        self.last_read().is_some_and(|at| recent_read(at, now))
    }
}

fn recent_read(at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) < READ_ACTIVITY_WINDOW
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

    /// The cause of an open at the start of the node, as text. A store that did not open is
    /// written to the boot error file of `home`.
    pub(crate) fn at_start(self, home: &Path) -> String {
        match self {
            Self::Before(cause) => cause,
            Self::Store { existing, cause } => {
                super::recovery::map_and_record_boot_error(home, existing, cause)
            }
        }
    }
}

impl KeySource {
    pub(crate) fn content_keys(&self, node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
        match self {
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
        derived_birth: _,
    } = entry;
    crate::snapshot_move::move_in(&folder).map_err(OpenError::Before)?;
    // A store that cannot be looked at is not taken for a missing one, or for a new one.
    let marker = folder.join(LAYOUT_FILE);
    let existing = match marker.try_exists() {
        Ok(found) => found && marker.is_file(),
        Err(error) => {
            return Err(OpenError::Before(format!(
                "the store of database {id} cannot be read: {error}"
            )))
        }
    };
    if !may_be_new && !existing {
        return Err(OpenError::Before(format!(
            "the store of database {id} is missing"
        )));
    }
    let seed = Zeroizing::new(signer.secret_key_bytes());
    let content_keys = keys.content_keys(&seed, &id).map_err(OpenError::Before)?;
    let capture = match captures {
        Captures::Always => true,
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
        &DatabaseConfig::local(folder.clone()),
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
    finish_opened_store(home, &id, &store, (existing, capture, restore)).await?;
    let is_link = matches!(keys, KeySource::Link { .. });
    Ok(Arc::new(Database {
        id,
        store,
        last_read: Mutex::new(None),
        shared: std::sync::atomic::AtomicBool::new(is_link),
        folder,
        keys,
    }))
}

async fn finish_opened_store(
    home: &Path,
    id: &str,
    store: &FoldDB,
    (existing, capture, restore): (bool, bool, bool),
) -> Result<(), OpenError> {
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
    let replacing = crate::snapshot_move::has_replacing_mark(home, id);
    if capture && !replacing {
        if let Some(author) = crate::database_author::of(home, id) {
            if author.creation().is_none() {
                if let Ok(Some(birth)) = crate::database_creation::persisted(store).await {
                    author
                        .bind_creation_entry(&birth)
                        .map_err(OpenError::Before)?;
                }
            }
        }
    }
    if !restore && !replacing {
        store
            .schema_manager()
            .recover_blocked_schemas()
            .await
            .map_err(|error| OpenError::Store {
                existing,
                cause: format!("cannot recover interrupted schema drop of database {id}: {error}"),
            })?;
    }
    Ok(())
}

/// One database the registries name: its id, and its entry or why it has none.
pub(crate) type Listed = (String, Result<Entry, String>);

/// Each database the registry of `home` names, the default one first. `default_sent`:
/// something sends the spool of the default database.
pub(crate) fn entries(home: &Path, registry: &owned::Tables, default_sent: bool) -> Vec<Listed> {
    let default_id = registry.default_id();
    let mut listed = Vec::new();
    for row in registry.rows() {
        let is_default = row.id == default_id;
        let given = matches!(row.read_key, owned::ReadKey::Given { .. });
        let may_be_new = crate::pairing_stores::may_create_store(home, &row.id, is_default, given);
        let entry = Entry::of_registry(home, &row, is_default, default_sent, may_be_new);
        listed.push((row.id, entry));
    }
    listed
}
