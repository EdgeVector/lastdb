//! Create and remove the databases of this node's registry, and derive their keys. The
//! one open (`crate::host::databases`) opens their stores.

use std::path::Path;

use fold_db::crypto::E2eKeys;
use fold_db::security::Ed25519KeyPair;
use zeroize::Zeroizing;

use super::{
    ensure_free, registry, snapshot, validate_create, Entry, OwnedError, ReadKey, State, Tables,
};
use crate::host::databases;
use crate::share_link::OpenedLink;

/// Inputs for [`Tables::create`] besides the home, signer, and birth mint.
pub(crate) struct CreateArgs<'a> {
    pub name: &'a str,
    pub source: Source,
}

/// Where the id of a new database comes from.
pub(crate) enum Source {
    /// A random database key: a new id and a random birth.
    Fresh,
    /// A retry key: the database key and the birth salt are derived from the
    /// node seed and the key (`database_creation::keyed`), so a retry returns the
    /// same database and every device of the owner signs the same birth.
    Keyed(String),
    /// A database another device of this owner created: the id only. This node
    /// holds no birth material; the birth comes from the relay.
    Join(String),
}

/// The id of a new database and, when this node makes the birth, its database
/// key seed and the derived salt of a keyed create.
type Resolved = (String, Option<[u8; 32]>);

impl Tables {
    pub(crate) async fn lock_creating(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.creating.lock().await
    }

    pub(crate) async fn create(
        &self,
        _creating: &tokio::sync::MutexGuard<'_, ()>,
        host: &crate::host::Host,
        args: CreateArgs<'_>,
        mint_birth: impl FnOnce(&str, [u8; 32]) -> Result<(), String>,
    ) -> Result<Entry, OwnedError> {
        // Direct-R2 may create additional owned databases; joining a share stays relay-only.
        if !host.direct_r2 {
            host.require_relay_database_management()?;
        }
        validate_create(args.name)?;
        let (id, birth) = self.resolve_source(&args, &host.keypair)?;
        let entry = Entry {
            id,
            name: Some(args.name.to_owned()),
            read_key: ReadKey::Derived,
            relay: None,
        };
        if !matches!(args.source, Source::Fresh) {
            let state = self.read()?;
            if let Some(existing) = state.rows.iter().find(|row| row.id == entry.id) {
                return if existing == &entry {
                    Ok(entry)
                } else {
                    Err(OwnedError::AlreadyRegistered)
                };
            }
            ensure_free(&state, args.name)?;
        }
        if let Some(salt) = birth {
            mint_birth(&entry.id, salt).map_err(|_| OwnedError::Unavailable)?;
        }
        self.create_registered(host, entry).await
    }

    pub(crate) fn accept(
        &self,
        _creating: &tokio::sync::MutexGuard<'_, ()>,
        host: &crate::host::Host,
        raw_link: &str,
        opened: &OpenedLink,
        name: Option<&str>,
    ) -> Result<Entry, OwnedError> {
        if host.direct_r2 {
            if !opened.is_direct_r2() {
                return Err(OwnedError::ClassicShareOnDirectR2);
            }
        } else {
            host.require_relay_database_management()?;
        }
        if let Some(name) = name {
            if !crate::profile::valid_database_name(name) {
                return Err(OwnedError::InvalidName);
            }
        }
        let entry = self.register_link(&host.home, raw_link, opened, name)?;
        if host.databases.get(&entry.id).is_none() {
            let sent = host.sends_spool();
            let opening = databases::Entry::of_registry(&host.home, &entry, false, sent, true)
                .map_err(|_| OwnedError::Unavailable)?;
            host.databases.wait(opening, databases::NOT_ASKED);
        }
        Ok(entry)
    }

    fn register_link(
        &self,
        home: &Path,
        raw_link: &str,
        opened: &OpenedLink,
        name: Option<&str>,
    ) -> Result<Entry, OwnedError> {
        let id = opened.database_id();
        let owner = opened.owner_hex();
        let key_hex = fold_db::hex::hex_lower(opened.content_key());
        let mut state = self.write()?;
        if name.is_some_and(|wanted| {
            state
                .rows
                .iter()
                .any(|row| row.id != id && row.name.as_deref() == Some(wanted))
        }) {
            return Err(OwnedError::SelectorInUse);
        }
        if let Some(at) = state.rows.iter().position(|row| row.id == id) {
            let existing = state.rows[at].clone();
            let ReadKey::Given {
                key: held_key,
                owner: held_owner,
                link: held_link,
            } = &existing.read_key
            else {
                return Err(OwnedError::SelectorInUse);
            };
            if held_key != &key_hex || held_owner != owner {
                return Err(OwnedError::SelectorInUse);
            }
            if moves_link(held_link, opened) {
                return self.replace_link(home, &mut state, at, raw_link, opened);
            }
            if name.is_some() && name != existing.name.as_deref() {
                return Err(OwnedError::SelectorInUse);
            }
            return Ok(existing);
        }
        let entry = Entry {
            id: id.to_owned(),
            name: name.map(str::to_owned),
            read_key: ReadKey::Given {
                key: key_hex,
                owner: owner.to_owned(),
                link: raw_link.to_owned(),
            },
            relay: Some(opened.relay_url()),
        };
        self.commit_entry(home, &mut state, entry.clone())
            .map_err(|error| error.kind)?;
        Ok(entry)
    }

    /// Keep the row and its name, and find the database where `opened` says it is now.
    fn replace_link(
        &self,
        home: &Path,
        state: &mut State,
        at: usize,
        raw_link: &str,
        opened: &OpenedLink,
    ) -> Result<Entry, OwnedError> {
        let before = state.rows[at].clone();
        if let ReadKey::Given { link, .. } = &mut state.rows[at].read_key {
            raw_link.clone_into(link);
        }
        state.rows[at].relay = Some(opened.relay_url());
        if let Err(error) = registry::write(home, &snapshot(&self.default_id, state)) {
            if !error.renamed {
                state.rows[at] = before;
            }
            tracing::warn!(error = %error, "database registry write failed");
            return Err(OwnedError::Unavailable);
        }
        Ok(state.rows[at].clone())
    }

    fn resolve_source(
        &self,
        args: &CreateArgs<'_>,
        signer: &Ed25519KeyPair,
    ) -> Result<Resolved, OwnedError> {
        match &args.source {
            Source::Fresh => {
                let (id, salt) = self.allocate(args.name, signer.public_key_bytes())?;
                Ok((id, Some(salt)))
            }
            Source::Keyed(key) => {
                let node_seed = Zeroizing::new(signer.secret_key_bytes());
                let salt = crate::database_creation::keyed_salt(&node_seed, key);
                let id = crate::database_creation::id_of(signer.public_key_bytes(), salt);
                Ok((id, Some(salt)))
            }
            Source::Join(id) => {
                mutation_log::DatabaseId::from_hex(id).map_err(|_| OwnedError::InvalidName)?;
                Ok((id.clone(), None))
            }
        }
    }

    /// Open the store of the new database with the one open, write its row, and add it to
    /// the table of the host.
    async fn create_registered(
        &self,
        host: &crate::host::Host,
        entry: Entry,
    ) -> Result<Entry, OwnedError> {
        let home = &host.home;
        let id = &entry.id;
        if host.databases.get(id).is_some() {
            return Err(OwnedError::AlreadyRegistered);
        }
        let sent = host.sends_spool();
        let opening = databases::Entry::of_registry(home, &entry, false, sent, true)
            .map_err(|_| OwnedError::Unavailable)?;
        // This device joins a database another device made: it does not hold the birth. The
        // row is written, and the store opens once the relay gives the birth.
        if !opening.holds_creation(home) {
            self.commit_create(home, entry.clone())
                .map_err(|error| error.kind)?;
            host.databases.wait(opening, databases::NOT_ASKED);
            return Ok(entry);
        }
        let Ok(database) = databases::open(home, &host.keypair, opening, false).await else {
            let _ = remove(home, id);
            return Err(OwnedError::Unavailable);
        };
        if let Err(error) = self.commit_create(home, entry.clone()) {
            if error.renamed {
                host.databases.insert(database);
            } else {
                let _ = database.store.shutdown().await;
                let _ = remove(home, id);
            }
            return Err(error.kind);
        }
        host.databases.insert(database);
        Ok(entry)
    }
}

/// Whether `opened` names a Direct Sync location that the held link does not. A link with
/// only a relay never replaces one with a location.
fn moves_link(held: &str, opened: &OpenedLink) -> bool {
    opened.is_direct_r2()
        && crate::share_link::open(held)
            .ok()
            .is_none_or(|held| held.owner_locator() != opened.owner_locator())
}

pub(super) fn content_keys(node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
    E2eKeys::from_content_key(*content_encryption_key(node_seed, id)?)
        .map_err(|_| "cannot derive owned database content key".into())
}

pub(super) fn content_encryption_key(
    node_seed: &[u8; 32],
    id: &str,
) -> Result<Zeroizing<[u8; 32]>, String> {
    let database =
        mutation_log::DatabaseId::from_hex(id).map_err(|_| "database id is not hex".to_owned())?;
    Ok(fold_db::crypto::unified::read_key(
        node_seed,
        database.as_bytes(),
    ))
}

fn remove(home: &Path, id: &str) -> Result<(), String> {
    let mut first_err = None;
    for root in [
        home.join("databases").join(id),
        home.join("log-sync").join(id),
    ] {
        if root.is_dir() {
            if let Err(error) = std::fs::remove_dir_all(&root) {
                if first_err.is_none() {
                    first_err = Some(format!("remove owned database {id}: {error}"));
                }
            }
        }
    }
    first_err.map_or(Ok(()), Err)
}
