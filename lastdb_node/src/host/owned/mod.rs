//! The registry of the databases this node made or joined as an owner.
//!
//! The registry file is `<home>/databases/registry.json`. It names the default database
//! of the home, whose store is `<home>/data`, and each other database, whose store is
//! `<home>/databases/<id>/data`. The registry holds no store: every store is opened by
//! the one open and held in the one table (`super::databases`).

use std::path::Path;
use std::sync::{Arc, RwLock};

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::FoldDB;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::Host;
use crate::profile::PublicationSpec;

mod registry;
mod store;

pub(crate) use registry::{
    find_shareable, find_shareable_database, registered_databases, registry_claims, validate_create,
};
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

tokio::task_local! {
    static ACTIVE_STORE: Arc<FoldDB>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Personal,
    Shareable,
}

impl Kind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Shareable => "shareable",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub kind: Kind,
    #[serde(default)]
    pub spec: Option<PublicationSpec>,
}

pub(crate) enum OwnedError {
    InvalidName,
    InvalidSpec,
    AlreadyRegistered,
    NotOwned,
    Unavailable,
}

impl OwnedError {
    pub(crate) fn status(self) -> (u16, &'static str) {
        match self {
            Self::InvalidName => (400, "invalid database name"),
            Self::InvalidSpec => (400, "invalid spec binding"),
            Self::AlreadyRegistered => (409, "database name is already registered"),
            Self::NotOwned => (404, "database is not registered"),
            Self::Unavailable => (503, "database registry is unavailable"),
        }
    }
}

struct State {
    registry_owner: Entry,
    owned: Vec<Entry>,
}

pub(crate) struct Tables {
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
        Ok(Self {
            state: RwLock::new(State {
                registry_owner: file.owner,
                owned: file.owned,
            }),
            creating: tokio::sync::Mutex::new(()),
        })
    }

    /// The row of the default database of the home.
    pub(crate) fn owner(&self) -> Result<Entry, OwnedError> {
        Ok(self.read()?.registry_owner.clone())
    }

    pub(crate) fn owned_entries(&self) -> Result<Vec<Entry>, OwnedError> {
        Ok(self.read()?.owned.clone())
    }

    /// The id of the database of this registry that `selector` names, by id or by name.
    pub(crate) fn id_of(&self, selector: &str) -> Result<Option<String>, OwnedError> {
        let state = self.read()?;
        let named =
            |entry: &&Entry| entry.id == selector || entry.name.as_deref() == Some(selector);
        Ok(std::iter::once(&state.registry_owner)
            .chain(state.owned.iter())
            .find(named)
            .map(|entry| entry.id.clone()))
    }

    pub(crate) fn bind_spec(
        &self,
        home: &Path,
        id: &str,
        spec: Option<PublicationSpec>,
    ) -> Result<Entry, OwnedError> {
        let mut state = self.write()?;
        let index = state
            .owned
            .iter()
            .position(|entry| entry.id == id)
            .ok_or(OwnedError::NotOwned)?;
        if state.owned[index].kind == Kind::Personal && spec.is_some() {
            return Err(OwnedError::InvalidSpec);
        }
        if state.owned[index].spec.as_ref().is_some_and(|binding| {
            database_policy::SpecBinding::is_whole_database_name(&binding.name)
        }) {
            return Err(OwnedError::InvalidSpec);
        }
        registry::validate_binding(spec.as_ref())?;
        let previous = state.owned[index].spec.clone();
        state.owned[index].spec = spec;
        let file = snapshot(&state);
        if let Err(error) = registry::write(home, &file) {
            if !error.renamed {
                state.owned[index].spec = previous;
            }
            tracing::warn!(error = %error, "owned database spec binding was not saved");
            return Err(OwnedError::Unavailable);
        }
        Ok(state.owned[index].clone())
    }

    /// The data directory of the store of the owned database `id`.
    pub(crate) fn data_dir(home: &Path, id: &str) -> std::path::PathBuf {
        home.join("databases").join(id).join("data")
    }

    fn allocate(&self, name: &str) -> Result<(String, Zeroizing<[u8; 32]>), OwnedError> {
        let state = self.read()?;
        ensure_free(&state, name)?;
        registry::fresh_db_key(&registry::used_ids(&state.registry_owner, &state.owned))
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
        if registry::used_ids(&state.registry_owner, &state.owned).contains(&entry.id) {
            return Err(CommitError::plain(OwnedError::AlreadyRegistered));
        }
        state.owned.push(entry);
        if let Err(error) = registry::write(home, &snapshot(&state)) {
            if !error.renamed {
                state.owned.pop();
            }
            tracing::warn!(error = %error, "owned database registry write failed");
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
    pub(crate) fn records(&self) -> Arc<FoldDB> {
        ACTIVE_STORE
            .try_with(Arc::clone)
            .unwrap_or_else(|_| Arc::clone(self.default_store()))
    }

    pub(crate) async fn with_records<T>(
        &self,
        store: Arc<FoldDB>,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        ACTIVE_STORE.scope(store, future).await
    }
}

fn ensure_free(state: &State, name: &str) -> Result<(), OwnedError> {
    let taken = state.registry_owner.name.as_deref() == Some(name)
        || state
            .owned
            .iter()
            .any(|entry| entry.name.as_deref() == Some(name));
    if taken {
        Err(OwnedError::AlreadyRegistered)
    } else {
        Ok(())
    }
}

fn snapshot(state: &State) -> registry::RegistryFile {
    registry::RegistryFile {
        format: registry::FORMAT,
        owner: state.registry_owner.clone(),
        owned: state.owned.clone(),
    }
}
