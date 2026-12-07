//! The one registry of every database on this node.
//!
//! The registry file is `<home>/databases/registry.json`. One list holds every database:
//! the default database (the one a request reaches when it names none, which is the one the
//! recovery phrase names), each database this node created or joined as an owner
//! (`read_key.source = "derived"`), and each database accepted from an open read link
//! (`read_key.source = "given"`). The registry holds no store: every store is opened by the
//! one open and held in the one table (`super::databases`).

use std::path::Path;
use std::sync::{Arc, RwLock};

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::FoldDB;
use zeroize::Zeroizing;

use super::Host;

mod registry;
mod store;

pub(crate) use registry::{preflight_home, registered_databases, validate_create};
pub(crate) use store::{CreateArgs, Source};

/// AES content key for one owned sibling. Callers must not treat this as a
/// signing seed.
pub(crate) fn content_encryption_key(
    node_seed: &[u8; 32],
    id: &str,
) -> Result<zeroize::Zeroizing<[u8; 32]>, String> {
    store::content_encryption_key(node_seed, id)
}

/// The keys of the store of the database `id` of this node's registry.
pub(crate) fn content_keys(node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
    store::content_keys(node_seed, id)
}

/// Write the registry of the staged home of a restore: the row of the default database and a
/// derived row for each other id in `ids`. A row has the id for its name, because the name of
/// the database is not on the relay. Whether this node may make a link of such a database is not
/// kept in the row: the signed grants of the database decide it, as they do for every database.
pub(crate) fn register_for_restore(
    home: &Path,
    node_seed: &[u8; 32],
    ids: &[String],
) -> Result<(), String> {
    let mut file = registry::load(home, node_seed)?;
    for id in ids {
        if file.databases.iter().any(|entry| &entry.id == id) {
            continue;
        }
        file.databases.push(Entry {
            id: id.clone(),
            name: Some(id.clone()),
            read_key: ReadKey::Derived,
            relay: None,
        });
    }
    registry::write(home, &file).map_err(|error| error.to_string())
}

/// Verify that `database_id` is registered and owned (`ReadKey::Derived`) in `home`.
pub(crate) fn require_owned_database(
    home: &Path,
    node_seed: &[u8; 32],
    database_id: &str,
) -> Result<(), String> {
    mutation_log::DatabaseId::from_hex(database_id)
        .map_err(|_| "database must be a 64-character lowercase hex database id".to_owned())?;
    let file = registry::load(home, node_seed)?;
    let Some(entry) = file.databases.iter().find(|entry| entry.id == database_id) else {
        return Err(format!(
            "database {database_id} is not registered in {}",
            home.display()
        ));
    };
    if !matches!(entry.read_key, ReadKey::Derived) {
        return Err(format!("database {database_id} is not owned by this node"));
    }
    Ok(())
}

/// Persist a received database into `<home>/databases/registry.json` when `lastdbd` is offline.
pub(crate) fn register_received_offline(
    home: &Path,
    node_seed: &[u8; 32],
    raw_link: &str,
) -> Result<(), String> {
    let _home_lock = super::lock_home(home)?;
    let opened = crate::share_link::open(raw_link).map_err(str::to_owned)?;
    let id = opened.database_id();
    let owner = opened.publisher_hex();
    let key_hex = Zeroizing::new(fold_db::hex::hex_lower(opened.content_key()));
    let mut file = registry::load(home, node_seed)?;
    if let Some(existing) = file.databases.iter().find(|row| row.id == id) {
        if let ReadKey::Given {
            key: existing_key,
            owner: existing_owner,
            ..
        } = &existing.read_key
        {
            if existing_key == key_hex.as_str() && existing_owner == owner {
                return Ok(());
            }
        }
        return Err("database selector already in use".into());
    }
    file.databases.push(Entry {
        id: id.to_owned(),
        name: None,
        read_key: ReadKey::Given {
            key: key_hex.as_str().to_owned(),
            owner: owner.to_owned(),
            link: raw_link.to_owned(),
        },
        relay: Some(opened.relay_url()),
    });
    registry::write(home, &file).map_err(|error| error.to_string())
}

tokio::task_local! {
    static ACTIVE_STORE: Arc<FoldDB>;
    static ACTIVE_DATABASE_ID: String;
}

pub(crate) use disk_format::dto_home::RegistryReadKeyFile as ReadKey;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub id: String,
    pub name: Option<String>,
    pub read_key: ReadKey,
    pub relay: Option<String>,
}

pub(crate) enum OwnedError {
    InvalidName,
    SelectorInUse,
    AlreadyRegistered,
    Unavailable,
}

impl OwnedError {
    pub(crate) fn status(self) -> (u16, String) {
        let fixed = |status, message: &str| (status, message.to_owned());
        match self {
            Self::InvalidName => fixed(400, "invalid database name"),
            Self::SelectorInUse => fixed(400, "database selector already in use"),
            Self::AlreadyRegistered => fixed(409, "database name is already registered"),
            Self::Unavailable => fixed(503, "database registry is unavailable"),
        }
    }
}

/// The rows of the registry, the row of the default database first.
struct State {
    rows: Vec<Entry>,
}

pub(crate) struct Tables {
    default_id: String,
    state: RwLock<State>,
    creating: tokio::sync::Mutex<()>,
}

struct CommitError {
    renamed: bool,
    kind: OwnedError,
}

impl CommitError {
    fn plain(kind: OwnedError) -> Self {
        Self {
            renamed: false,
            kind,
        }
    }
}

impl Tables {
    /// Read the registry of `home`, and write it when the home has none.
    pub(crate) fn open(home: &Path, node_seed: &[u8; 32]) -> Result<Self, String> {
        let file = registry::load(home, node_seed)?;
        if registry::read(home)?.is_none() {
            registry::write(home, &file).map_err(|error| error.to_string())?;
        }
        let default_id = file.default_id;
        let mut rows = file.databases;
        rows.sort_by_key(|entry| entry.id != default_id);
        Ok(Self {
            default_id,
            state: RwLock::new(State { rows }),
            creating: tokio::sync::Mutex::new(()),
        })
    }

    /// The id of the database a request reaches when it names none.
    pub(crate) fn default_id(&self) -> &str {
        &self.default_id
    }

    /// Every row of the registry, the row of the default database first.
    pub(crate) fn rows(&self) -> Vec<Entry> {
        match self.state.read() {
            Ok(state) => state.rows.clone(),
            Err(poisoned) => poisoned.into_inner().rows.clone(),
        }
    }

    /// The row of this registry that `selector` names, by id or by name.
    pub(crate) fn row_of(&self, selector: &str) -> Option<Entry> {
        self.rows()
            .into_iter()
            .find(|entry| entry.id == selector || entry.name.as_deref() == Some(selector))
    }

    /// The id of the database of this registry that `selector` names, by id or by name.
    pub(crate) fn id_of(&self, selector: &str) -> Option<String> {
        self.row_of(selector).map(|entry| entry.id)
    }

    /// The data directory of the store of the owned database `id`.
    pub(crate) fn data_dir(home: &Path, id: &str) -> std::path::PathBuf {
        home.join(disk_format::layout::DATABASES_DIR)
            .join(id)
            .join(disk_format::layout::DATABASE_DATA_DIR)
    }

    fn allocate(&self, name: &str) -> Result<(String, Zeroizing<[u8; 32]>), OwnedError> {
        let state = self.read()?;
        ensure_free(&state, name)?;
        registry::fresh_db_key(&used_ids(&state))
    }

    fn commit_create(&self, home: &Path, entry: Entry) -> Result<(), CommitError> {
        let mut state = self
            .write()
            .map_err(|_| CommitError::plain(OwnedError::Unavailable))?;
        let name = entry
            .name
            .as_deref()
            .ok_or(OwnedError::Unavailable)
            .map_err(CommitError::plain)?;
        ensure_free(&state, name).map_err(CommitError::plain)?;
        if used_ids(&state).contains(&entry.id) {
            return Err(CommitError::plain(OwnedError::AlreadyRegistered));
        }
        self.commit_entry(home, &mut state, entry)
    }

    fn commit_entry(
        &self,
        home: &Path,
        state: &mut State,
        entry: Entry,
    ) -> Result<(), CommitError> {
        state.rows.push(entry);
        if let Err(error) = registry::write(home, &snapshot(&self.default_id, state)) {
            if !error.renamed {
                state.rows.pop();
            }
            tracing::warn!(error = %error, "database registry write failed");
            return Err(CommitError {
                renamed: error.renamed,
                kind: OwnedError::Unavailable,
            });
        }
        Ok(())
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, State>, OwnedError> {
        self.state.read().map_err(|_| OwnedError::Unavailable)
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, State>, OwnedError> {
        self.state.write().map_err(|_| OwnedError::Unavailable)
    }
}

impl Host {
    /// The store of the database this request runs in: the one it named, or the default
    /// one when it named none. `Err` when it named none and the default database is not
    /// open on this node.
    pub(crate) fn records(&self) -> Result<Arc<FoldDB>, super::databases::Unavailable> {
        match ACTIVE_STORE.try_with(Arc::clone) {
            Ok(store) => Ok(store),
            Err(_) => self.default_store(),
        }
    }

    /// The id of the database this request runs in, or the default database id when none is scoped.
    pub(crate) fn active_database_id(&self) -> String {
        ACTIVE_DATABASE_ID
            .try_with(Clone::clone)
            .unwrap_or_else(|_| self.owned.default_id().to_owned())
    }

    /// Record a local read on the active database, returning true if it was quiet
    /// and background sync should be woken by the caller.
    pub(crate) fn note_active_read(&self) -> bool {
        let id = self.active_database_id();
        self.databases
            .find(&id)
            .and_then(Result::ok)
            .is_some_and(|database| database.note_read())
    }

    pub(crate) async fn with_records<T>(
        &self,
        store: Arc<FoldDB>,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        ACTIVE_STORE.scope(store, future).await
    }

    pub(crate) async fn with_database<T>(
        &self,
        id: String,
        store: Arc<FoldDB>,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        ACTIVE_DATABASE_ID
            .scope(id, ACTIVE_STORE.scope(store, future))
            .await
    }
}

fn ensure_free(state: &State, name: &str) -> Result<(), OwnedError> {
    let taken = state
        .rows
        .iter()
        .any(|entry| entry.name.as_deref() == Some(name));
    if taken {
        Err(OwnedError::AlreadyRegistered)
    } else {
        Ok(())
    }
}

fn used_ids(state: &State) -> std::collections::HashSet<String> {
    state.rows.iter().map(|entry| entry.id.clone()).collect()
}

/// The registry as its file holds it: the default database first, then every other database.
fn snapshot(default_id: &str, state: &State) -> registry::RegistryFile {
    let mut databases = state.rows.clone();
    databases.sort_by_key(|entry| entry.id != default_id);
    registry::RegistryFile {
        format: registry::FORMAT,
        default_id: default_id.to_owned(),
        databases,
    }
}
