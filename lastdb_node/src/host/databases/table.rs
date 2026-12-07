//! The table of the databases of the node, by id.
//!
//! A database the registries name is in the table whether its store opened or not. One that
//! did not open holds the cause: the node starts and serves the others, a request to it gets
//! the cause, the status of the node shows it, and the next start opens it again. The rule is
//! the same for every database, the default one included.
//!
//! A database whose birth this node did not learn yet is in the table too, and its store is
//! not open: it waits. A request to it gets the cause, as for a database that is held. The
//! turn that learns its birth from the relay installs the newest snapshot, when the relay
//! holds one, and opens the store (`crate::log_sync::open_waiting`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::{Database, Entry};

/// A database of the table whose store is not open on this node.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Unavailable {
    /// The id of the database.
    pub id: String,
    /// Why its store did not open.
    pub error: String,
}

impl std::fmt::Display for Unavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "database {} is unavailable on this node: {}",
            self.id, self.error
        )
    }
}

impl From<Unavailable> for String {
    fn from(unavailable: Unavailable) -> Self {
        unavailable.to_string()
    }
}

/// What a request to a held database is told.
const HELD: &str = "it takes the newest snapshot of the database; ask again in a moment";

/// What a request to a waiting database is told after the cause.
const WAITS: &str = "the node opens it when the relay gives the birth of the database";

enum Slot {
    Open(Arc<Database>),
    Failed(String),
    /// The store is not open: this node did not learn the birth of the database yet.
    Waiting {
        entry: Entry,
        cause: String,
    },
}

/// The databases of the node, by id.
pub(crate) struct Table {
    default_id: String,
    rows: RwLock<HashMap<String, Slot>>,
    /// Why a registry could not be listed at the start, when one could not.
    listing_error: Option<String>,
    /// The databases that are open and do not answer requests yet: each takes a snapshot.
    held: RwLock<HashSet<String>>,
}

impl Table {
    /// An empty table. `default_id` names the database a request reaches when it names none.
    pub(crate) fn new(default_id: &str, listing_error: Option<String>) -> Self {
        Self {
            default_id: default_id.to_owned(),
            rows: RwLock::new(HashMap::new()),
            listing_error,
            held: RwLock::new(HashSet::new()),
        }
    }

    /// Why a registry could not be listed at the start.
    pub(crate) fn listing_error(&self) -> Option<&str> {
        self.listing_error.as_deref()
    }

    /// The database a request reaches when it names none, when it is open.
    pub(crate) fn default(&self) -> Result<Arc<Database>, Unavailable> {
        self.find(&self.default_id).unwrap_or_else(|| {
            Err(Unavailable {
                id: self.default_id.clone(),
                error: "its store is not open".to_owned(),
            })
        })
    }

    /// The database `id` as a request sees it: open, or why it does not answer. `None` when
    /// the table does not hold it. A database that is held answers no request: its store is
    /// open, and it is not caught up yet.
    pub(crate) fn find(&self, id: &str) -> Option<Result<Arc<Database>, Unavailable>> {
        let refused = |error: String| Unavailable {
            id: id.to_owned(),
            error,
        };
        if self.is_held(id) {
            return Some(Err(refused(HELD.to_owned())));
        }
        self.read().get(id).map(|slot| match slot {
            Slot::Open(database) => Ok(Arc::clone(database)),
            Slot::Failed(error) => Err(refused(format!(
                "{error}; the node opens it again when it starts"
            ))),
            Slot::Waiting { cause, .. } => Err(refused(format!("{cause}; {WAITS}"))),
        })
    }

    /// The open database `id`, held or not. The sync of the database uses it; a request
    /// uses [`Self::find`].
    pub(crate) fn get(&self, id: &str) -> Option<Arc<Database>> {
        match self.read().get(id) {
            Some(Slot::Open(database)) => Some(Arc::clone(database)),
            Some(Slot::Failed(_) | Slot::Waiting { .. }) | None => None,
        }
    }

    /// The database of `entry` waits: this node did not learn its birth yet, and its store is
    /// not open. One that is open stays open.
    pub(crate) fn wait(&self, entry: Entry, cause: &str) {
        let mut rows = self.write();
        if !matches!(rows.get(&entry.id), Some(Slot::Open(_))) {
            let cause = cause.to_owned();
            rows.insert(entry.id.clone(), Slot::Waiting { entry, cause });
        }
    }

    /// The entry of the database `id`, when it waits.
    pub(crate) fn waiting_entry(&self, id: &str) -> Option<Entry> {
        match self.read().get(id) {
            Some(Slot::Waiting { entry, .. }) => Some(entry.clone()),
            _ => None,
        }
    }

    /// Why the database `id` still waits, from the turn that asked the relay.
    pub(crate) fn still_waits(&self, id: &str, why: String) {
        let mut rows = self.write();
        if let Some(Slot::Waiting { cause, .. }) = rows.get_mut(id) {
            *cause = why;
        }
    }

    /// Every database that waits for its birth, ordered by id, with the cause.
    pub(crate) fn waiting(&self) -> Vec<Unavailable> {
        let mut waiting: Vec<Unavailable> = self
            .read()
            .iter()
            .filter_map(|(id, slot)| match slot {
                Slot::Waiting { cause, .. } => Some(Unavailable {
                    id: id.clone(),
                    error: cause.clone(),
                }),
                Slot::Open(_) | Slot::Failed(_) => None,
            })
            .collect();
        waiting.sort_by(|a, b| a.id.cmp(&b.id));
        waiting
    }

    /// From now on the database `id` answers no request, until [`Self::release`]. A join
    /// calls it before the store opens on an installed snapshot, so no request reaches the
    /// store before it is adopted.
    pub(crate) fn hold(&self, id: &str) {
        let mut held = match self.held.write() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        held.insert(id.to_owned());
    }

    /// The database `id` answers requests again. `true` when it was held.
    pub(crate) fn release(&self, id: &str) -> bool {
        let mut held = match self.held.write() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        held.remove(id)
    }

    pub(crate) fn is_held(&self, id: &str) -> bool {
        match self.held.read() {
            Ok(held) => held.contains(id),
            Err(poisoned) => poisoned.into_inner().contains(id),
        }
    }

    /// True while `database` is the active open handle in the table and is not held back.
    pub(crate) fn is_serving(&self, database: &Database) -> bool {
        if self.is_held(&database.id) {
            return false;
        }
        matches!(
            self.read().get(&database.id),
            Some(Slot::Open(current)) if std::ptr::eq(Arc::as_ptr(current), database)
        )
    }

    /// Add a database that the one open opened. One that is already open under the id stays.
    pub(crate) fn insert(&self, database: Arc<Database>) {
        let mut rows = self.write();
        if !matches!(rows.get(&database.id), Some(Slot::Open(_))) {
            rows.insert(database.id.clone(), Slot::Open(database));
        }
    }

    /// Keep why the store of the database `id` did not open. One that is open stays open.
    pub(crate) fn fail(&self, id: &str, error: String) {
        let mut rows = self.write();
        if !matches!(rows.get(id), Some(Slot::Open(_))) {
            rows.insert(id.to_owned(), Slot::Failed(error));
        }
    }

    /// Fail a database that is still held back from serving (for example, when post-open
    /// snapshot adoption fails) and return the evicted open handle so the caller can shut it down.
    pub(crate) fn evict_held(&self, id: &str, error: String) -> Option<Arc<Database>> {
        let mut held = match self.held.write() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut rows = self.write();
        held.remove(id);
        match rows.insert(id.to_owned(), Slot::Failed(error)) {
            Some(Slot::Open(database)) => Some(database),
            _ => None,
        }
    }

    /// Every open database, ordered by id, the default one last.
    pub(crate) fn all(&self) -> Vec<Arc<Database>> {
        let mut all: Vec<Arc<Database>> = self
            .read()
            .values()
            .filter_map(|slot| match slot {
                Slot::Open(database) => Some(Arc::clone(database)),
                Slot::Failed(_) | Slot::Waiting { .. } => None,
            })
            .collect();
        all.sort_by_key(|database| (database.id == self.default_id, database.id.clone()));
        all
    }

    /// Every database whose store did not open, ordered by id.
    pub(crate) fn unavailable(&self) -> Vec<Unavailable> {
        let mut failed: Vec<Unavailable> = self
            .read()
            .iter()
            .filter_map(|(id, slot)| match slot {
                Slot::Open(_) | Slot::Waiting { .. } => None,
                Slot::Failed(error) => Some(Unavailable {
                    id: id.clone(),
                    error: error.clone(),
                }),
            })
            .collect();
        failed.sort_by(|a, b| a.id.cmp(&b.id));
        failed
    }

    /// Close every open database: each store flushes. Every store is tried, and the errors
    /// are joined. The default database closes last, because the files of the node are in its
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

    fn read(&self) -> RwLockReadGuard<'_, HashMap<String, Slot>> {
        match self.rows.read() {
            Ok(rows) => rows,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn write(&self) -> RwLockWriteGuard<'_, HashMap<String, Slot>> {
        match self.rows.write() {
            Ok(rows) => rows,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}
