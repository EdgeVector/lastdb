//! Create and remove the databases of this node's registry, and derive their keys. The
//! one open (`crate::host::databases`) opens their stores.

use std::path::Path;

use fold_db::crypto::E2eKeys;
use fold_db::security::Ed25519KeyPair;
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use super::{ensure_free, validate_create, Entry, OwnedError, ReadKey, Tables};
use crate::host::databases;
use crate::profile::PublicationSpec;
use crate::share_link::OpenedLink;

/// Domain for owned-database content keys. Personal uses the node seed through
/// `E2eKeys::from_ed25519_seed`. Publication homes use a different salt.
const OWNED_CONTENT_DOMAIN: &[u8] = b"lastdb:owned-database:content:v1";

/// Inputs for [`Tables::create`] besides the home, signer, and birth mint.
pub(crate) struct CreateArgs<'a> {
    pub name: &'a str,
    pub spec: Option<PublicationSpec>,
    pub source: Source,
}

/// Where the id of a new database comes from.
pub(crate) enum Source {
    /// A random database key: a new id and a random birth.
    Fresh,
    /// A retry key: the database key and the birth salt are derived from the
    /// node seed and the key (`database_birth::keyed`), so a retry returns the
    /// same database and every device of the owner signs the same birth.
    Keyed(String),
    /// A database another device of this owner created: the id only. This node
    /// holds no birth material; the birth comes from the relay.
    Join(String),
}

/// The id of a new database and, when this node makes the birth, its database
/// key seed and the derived salt of a keyed create.
type Resolved = (String, Option<(Zeroizing<[u8; 32]>, Option<[u8; 32]>)>);

impl Tables {
    pub(crate) async fn lock_creating(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.creating.lock().await
    }

    pub(crate) async fn create(
        &self,
        _creating: &tokio::sync::MutexGuard<'_, ()>,
        host: &crate::host::Host,
        args: CreateArgs<'_>,
        mint_birth: impl FnOnce(&str, &[u8; 32], Option<[u8; 32]>) -> Result<(), String>,
    ) -> Result<Entry, OwnedError> {
        validate_create(args.name, args.spec.as_ref())?;
        let (id, birth) = self.resolve_source(&args, &host.keypair)?;
        let entry = Entry {
            id,
            name: Some(args.name.to_owned()),
            read_key: ReadKey::Derived,
            spec: args.spec,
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
        if let Some((seed, salt)) = &birth {
            mint_birth(&entry.id, seed, *salt).map_err(|_| OwnedError::Unavailable)?;
        }
        self.create_registered(host, entry).await
    }

    pub(crate) async fn accept(
        &self,
        _creating: &tokio::sync::MutexGuard<'_, ()>,
        host: &crate::host::Host,
        raw_link: &str,
        opened: &OpenedLink,
        name: Option<&str>,
    ) -> Result<Entry, OwnedError> {
        if let Some(name) = name {
            if !crate::profile::valid_database_name(name) {
                return Err(OwnedError::InvalidName);
            }
        }
        let entry = self.register_link(&host.home, raw_link, opened, name)?;
        let opening = databases::Entry::of_registry(&host.home, &entry, true)
            .map_err(|_| OwnedError::Unavailable)?;
        host.databases.wait(opening, databases::NOT_ASKED);
        if let crate::log_sync::Waited::Failed(error) =
            crate::log_sync::open_waiting(host, &entry.id).await
        {
            tracing::warn!(target: "lastdbd::boot", id = %entry.id, %error, "a received database did not open");
            return Err(OwnedError::Unavailable);
        }
        crate::log_sync::wake_loop();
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
        let owner = opened.publisher_hex();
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
        if let Some(existing) = state.rows.iter().find(|row| row.id == id) {
            return match &existing.read_key {
                ReadKey::Given {
                    key: existing_key,
                    owner: existing_owner,
                    ..
                } if existing_key == &key_hex
                    && existing_owner == owner
                    && (name.is_none() || name == existing.name.as_deref()) =>
                {
                    Ok(existing.clone())
                }
                _ => Err(OwnedError::SelectorInUse),
            };
        }
        let binding = database_policy::SpecBinding::whole_database();
        let entry = Entry {
            id: id.to_owned(),
            name: name.map(str::to_owned),
            read_key: ReadKey::Given {
                key: key_hex,
                owner: owner.to_owned(),
                link: raw_link.to_owned(),
            },
            spec: Some(PublicationSpec {
                name: binding.name().to_owned(),
                version: binding.version(),
            }),
            relay: None,
        };
        self.commit_entry(home, &mut state, entry.clone())
            .map_err(|error| error.kind)?;
        Ok(entry)
    }

    fn resolve_source(
        &self,
        args: &CreateArgs<'_>,
        signer: &Ed25519KeyPair,
    ) -> Result<Resolved, OwnedError> {
        match &args.source {
            Source::Fresh => {
                let (id, seed) = self.allocate(args.name)?;
                Ok((id, Some((seed, None))))
            }
            Source::Keyed(key) => {
                let node_seed = Zeroizing::new(signer.secret_key_bytes());
                let keyed = crate::database_birth::keyed(&node_seed, key);
                let db_key = app_identity_crypto::SigningKey::from_bytes(&keyed.seed);
                let id = app_identity_crypto::hex_lower(&db_key.verifying_key().to_bytes());
                mutation_log::DatabaseId::from_hex(&id).map_err(|_| OwnedError::Unavailable)?;
                Ok((id, Some((keyed.seed, Some(keyed.salt)))))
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
        let opening = databases::Entry::of_registry(home, &entry, true)
            .map_err(|_| OwnedError::Unavailable)?;
        // This device joins a database another device made: it does not hold the birth. The
        // row is written, and the store opens once the relay gives the birth.
        if !opening.holds_birth(home) {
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

pub(super) fn content_keys(node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
    let mut seed = Zeroizing::new([0u8; 32]);
    Hkdf::<Sha256>::new(Some(OWNED_CONTENT_DOMAIN), node_seed)
        .expand(id.as_bytes(), seed.as_mut())
        .map_err(|_| "cannot derive owned database content key")?;
    E2eKeys::from_ed25519_seed(&seed).map_err(|_| "cannot derive owned database content key".into())
}

pub(super) fn content_encryption_key(
    node_seed: &[u8; 32],
    id: &str,
) -> Result<Zeroizing<[u8; 32]>, String> {
    Ok(Zeroizing::new(
        content_keys(node_seed, id)?.encryption_key(),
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
