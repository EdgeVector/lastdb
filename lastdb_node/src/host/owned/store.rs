//! Open, create, and remove owned sibling stores. The owner store is not handled here.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::FoldDB;
use fold_db::security::Ed25519KeyPair;
use fold_db::storage::config::DatabaseConfig;
use fold_db::storage::disk_pack::NODE_MARKER;
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use super::{ensure_free, validate_create, Entry, Kind, OwnedError, Tables};
use crate::profile::PublicationSpec;

/// Domain for owned-database content keys. Personal uses the node seed through
/// `E2eKeys::from_ed25519_seed`. Publication homes use a different salt.
const OWNED_CONTENT_DOMAIN: &[u8] = b"lastdb:owned-database:content:v1";

/// Inputs for [`Tables::create`] besides the home, signer, and birth mint.
pub(crate) struct CreateArgs<'a> {
    pub name: &'a str,
    pub kind: Kind,
    pub spec: Option<PublicationSpec>,
    pub source: Source,
    pub reserved_ids: &'a [String],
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

    pub(crate) fn claims(&self, id: &str, name: Option<&str>) -> Result<bool, OwnedError> {
        let state = self.read()?;
        let claimed = |entry: &Entry| {
            entry.id == id || name.is_some_and(|wanted| entry.name.as_deref() == Some(wanted))
        };
        Ok(claimed(&state.registry_owner) || state.owned.iter().any(claimed))
    }

    pub(crate) async fn create(
        &self,
        _creating: &tokio::sync::MutexGuard<'_, ()>,
        home: &Path,
        signer: Arc<Ed25519KeyPair>,
        args: CreateArgs<'_>,
        mint_birth: impl FnOnce(&str, &[u8; 32], Option<[u8; 32]>) -> Result<(), String>,
    ) -> Result<Entry, OwnedError> {
        if args.kind == Kind::Personal && args.spec.is_some() {
            return Err(OwnedError::InvalidSpec);
        }
        validate_create(args.name, args.spec.as_ref())?;
        let (id, birth) = self.resolve_source(&args, &signer)?;
        let entry = Entry {
            id,
            name: Some(args.name.to_owned()),
            kind: args.kind,
            spec: args.spec,
        };
        if !matches!(args.source, Source::Fresh) {
            let state = self.read()?;
            if let Some(existing) = state.owned.iter().find(|row| row.id == entry.id) {
                return if existing == &entry {
                    Ok(entry)
                } else {
                    Err(OwnedError::AlreadyRegistered)
                };
            }
            ensure_free(&state, args.name)?;
            if state.registry_owner.id == entry.id {
                return Err(OwnedError::AlreadyRegistered);
            }
        }
        if args.reserved_ids.contains(&entry.id) {
            return Err(OwnedError::AlreadyRegistered);
        }
        if let (Kind::Shareable, Some((seed, salt))) = (entry.kind, &birth) {
            mint_birth(&entry.id, seed, *salt).map_err(|_| OwnedError::Unavailable)?;
        }
        self.create_registered(home, signer, entry).await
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

    async fn create_registered(
        &self,
        home: &Path,
        signer: Arc<Ed25519KeyPair>,
        entry: Entry,
    ) -> Result<Entry, OwnedError> {
        let id = &entry.id;
        let Ok(store) = open(home, &entry, &signer, true).await else {
            let _ = remove(home, id);
            return Err(OwnedError::Unavailable);
        };
        if let Err(error) = self.commit_create(home, entry.clone(), Arc::clone(&store)) {
            if !error.renamed {
                let _ = store.shutdown().await;
                let _ = remove(home, id);
            }
            return Err(error.kind);
        }
        Ok(entry)
    }
}

pub(super) async fn open_all(
    home: &Path,
    owned: &[Entry],
    signer: &Arc<Ed25519KeyPair>,
) -> Result<HashMap<String, Arc<FoldDB>>, String> {
    let mut stores = HashMap::new();
    for entry in owned {
        let store = open(home, entry, signer, false).await?;
        stores.insert(entry.id.clone(), store);
    }
    Ok(stores)
}

pub(super) async fn open(
    home: &Path,
    entry: &Entry,
    signer: &Ed25519KeyPair,
    create: bool,
) -> Result<Arc<FoldDB>, String> {
    let id = &entry.id;
    let root = home.join("databases").join(id);
    let data = root.join("data");
    if !create && !data.join(NODE_MARKER).is_file() {
        return Err(format!("owned database {id} store is missing"));
    }
    let node_seed = Zeroizing::new(signer.secret_key_bytes());
    let keys = content_keys(&node_seed, id)?;
    // A shared database captures every write: the commit seals it and signs it as
    // the next entry of this device's stream, as the personal database does, and
    // the sender sends the spool. A personal sibling is not on the signed log and
    // captures nothing.
    let capture_author = match entry.kind {
        Kind::Shareable => {
            let read_key = content_encryption_key(&node_seed, id)?;
            let author =
                crate::database_author::DatabaseAuthor::of_owned(home, &node_seed, id, read_key)?;
            Some(author as Arc<dyn fold_db::storage::disk_backup::accepted::CaptureAuthor>)
        }
        Kind::Personal => None,
    };
    std::fs::create_dir_all(&data)
        .map_err(|error| format!("create owned database dir: {error}"))?;
    fold_db::fold_db_core::factory::create_fold_db_with_options(
        &DatabaseConfig::local(data),
        &keys,
        signer,
        fold_db::fold_db_core::factory::FoldDbOptions {
            capture_accepted: capture_author.is_some(),
            capture_author,
        },
    )
    .await
    .map_err(|error| format!("open owned database {id}: {error}"))
}

/// Move the store files in `data` aside to `old`, then the files staged in `staged` into `data`.
/// No store may be open on `data`. When the second move fails, the old files go back. A stop
/// between the two moves leaves no `data`: the call then only moves the staged files in.
pub(crate) fn swap_in(data: &Path, old: &Path, staged: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(old) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!(
                "remove a store left from an earlier restore: {error}"
            ));
        }
        _ => {}
    }
    match std::fs::rename(data, old) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("move the old store aside: {error}"));
        }
        _ => {}
    }
    if let Err(error) = std::fs::rename(staged, data) {
        let _ = std::fs::rename(old, data);
        return Err(format!("move the restored store in: {error}"));
    }
    Ok(())
}

fn content_keys(node_seed: &[u8; 32], id: &str) -> Result<E2eKeys, String> {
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
