//! One lock for each database, so work on one never waits for work on another.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

type Locks = Mutex<HashMap<(PathBuf, String), Arc<tokio::sync::Mutex<()>>>>;

/// The locks of one kind of work, by home and database id.
pub(super) struct DatabaseLocks(LazyLock<Locks>);

impl DatabaseLocks {
    pub(super) const fn new() -> Self {
        Self(LazyLock::new(Locks::default))
    }

    pub(super) fn of(&self, home: &Path, database_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            locks
                .entry((home.to_path_buf(), database_id.to_owned()))
                .or_default(),
        )
    }
}
