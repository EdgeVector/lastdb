//! The table of the databases of the node, by id.
//!
//! A database the registries name is in the table whether its store opened or not. One that
//! did not open holds the cause: the node starts and serves the others, a request to it gets
//! the cause, the status of the node shows it, and the next start opens it again. The rule is
//! the same for every database, the default one included.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::Database;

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
            "database {} is unavailable on this node: {}; the node opens it again when it starts",
            self.id, self.error
        )
    }
}

impl From<Unavailable> for String {
    fn from(unavailable: Unavailable) -> Self {
        unavailable.to_string()
    }
}

enum Slot {
    Open(Arc<Database>),
    Failed(String),
}

/// The databases of the node, by id.
pub(crate) struct Table {
    default_id: String,
    rows: RwLock<HashMap<String, Slot>>,
    /// Why a registry could not be listed at the start, when one could not.
    listing_error: Option<String>,
}

impl Table {
    /// An empty table. `default_id` names the database a request reaches when it names none.
    pub(crate) fn new(default_id: &str, listing_error: Option<String>) -> Self {
        Self {
            default_id: default_id.to_owned(),
            rows: RwLock::new(HashMap::new()),
            listing_error,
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

    /// The database `id`: open, or why it is not. `None` when the table does not hold it.
    pub(crate) fn find(&self, id: &str) -> Option<Result<Arc<Database>, Unavailable>> {
        self.read().get(id).map(|slot| match slot {
            Slot::Open(database) => Ok(Arc::clone(database)),
            Slot::Failed(error) => Err(Unavailable {
                id: id.to_owned(),
                error: error.clone(),
            }),
        })
    }

    /// The open database `id`.
    pub(crate) fn get(&self, id: &str) -> Option<Arc<Database>> {
        self.find(id).and_then(Result::ok)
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

    /// Every open database, ordered by id, the default one last.
    pub(crate) fn all(&self) -> Vec<Arc<Database>> {
        let mut all: Vec<Arc<Database>> = self
            .read()
            .values()
            .filter_map(|slot| match slot {
                Slot::Open(database) => Some(Arc::clone(database)),
                Slot::Failed(_) => None,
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
                Slot::Open(_) => None,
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
