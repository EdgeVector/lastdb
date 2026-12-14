//! Birth material for databases this node made.
//!
//! A database id is `SHA-256("id.database" ‖ 0x00 ‖ owner ‖ salt)`. The salt is
//! kept here so the creation entry can be authored later. The entry is a pure
//! function of the owner key and the salt, so authoring it again yields the
//! same bytes and never equivocates against a copy already on a relay.
//!
//! Every shared database this node creates has a birth. A create without a key
//! picks a random salt. A create with an `Idempotency-Key` derives the salt
//! from the node seed and the key ([`keyed_salt`]), so a retry, or another
//! device of the owner with the same key, makes the same database and the same
//! birth bytes. Only a device that joins a database by id has no birth
//! material; it takes the birth from the relay.

use mutation_log::{author_birth, AcceptedMeta, EntryHash, Hex32, NodeKey, SignedEntry};

use crate::author_identity::AuthorIdentity;
use crate::profile::private_fs as disk;

const LIMIT: usize = 4096;

/// Which database of the owner a creation salt is for: the one made with this
/// `Idempotency-Key`. The context is this prefix and the key.
const KEYED_CONTEXT_PREFIX: &[u8] = disk_format::crypto::KEYED_SALT_CONTEXT_PREFIX;

/// The longest `Idempotency-Key` a create takes.
pub(crate) const MAX_CREATE_KEY: usize = lastdb_api::limits::MAX_CREATE_IDEMPOTENCY_KEY_BYTES;

/// The creation salt of the database made with the idempotency `key`.
pub(crate) fn keyed_salt(node_seed: &[u8; 32], key: &str) -> [u8; 32] {
    fold_db::crypto::unified::database_salt(
        node_seed,
        &[KEYED_CONTEXT_PREFIX, key.as_bytes()].concat(),
    )
}

/// The 64-hex id of the database of `owner` with `salt`.
pub(crate) fn id_of(owner: [u8; 32], salt: [u8; 32]) -> String {
    mutation_log::database_id(&NodeKey::from_bytes(owner), &Hex32::from_bytes(salt)).to_hex()
}

/// What a node keeps to author the birth of a database again.
pub(crate) struct BirthMaterial {
    db_salt: Hex32,
}

impl BirthMaterial {
    fn to_disk(&self) -> disk_format::dto_sync::BirthMaterialFile {
        disk_format::dto_sync::BirthMaterialFile {
            db_salt: self.db_salt.to_hex(),
        }
    }

    fn from_disk(file: disk_format::dto_sync::BirthMaterialFile) -> Result<Self, String> {
        let disk_format::dto_sync::BirthMaterialFile { db_salt } = file;
        Ok(Self {
            db_salt: Hex32::from_hex(&db_salt).map_err(|_| "birth material is invalid")?,
        })
    }
}

fn path(home: &std::path::Path, database_id: &str) -> std::path::PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(disk_format::layout::LOG_SYNC_BIRTH_FILE)
}

/// Keep the creation salt of a database this node makes.
pub(crate) fn mint(
    home: &std::path::Path,
    database_id: &str,
    owner: [u8; 32],
    salt: [u8; 32],
) -> Result<(), String> {
    if id_of(owner, salt) != database_id {
        return Err("the creation salt does not match the database id".into());
    }
    let material = BirthMaterial {
        db_salt: Hex32::from_bytes(salt),
    };
    let bytes =
        serde_json::to_vec(&material.to_disk()).map_err(|_| "cannot encode birth material")?;
    disk::write_private(&path(home, database_id), &bytes)
        .map_err(|_| "cannot write birth material".into())
}

/// The birth material of the personal database, known from the node seed alone.
pub(crate) fn derived(node_seed: &[u8; 32]) -> BirthMaterial {
    BirthMaterial {
        db_salt: Hex32::from_bytes(crate::personal_identity::birth_salt(node_seed)),
    }
}

/// The birth material this node keeps for `database_id`, if it made the database.
pub(crate) fn load(
    home: &std::path::Path,
    database_id: &str,
) -> Result<Option<BirthMaterial>, String> {
    let Some(bytes) = disk::read_limited(&path(home, database_id), LIMIT)
        .map_err(|_| "cannot read birth material")?
    else {
        return Ok(None);
    };
    let wire: disk_format::dto_sync::BirthMaterialFile =
        serde_json::from_slice(&bytes).map_err(|_| "birth material is invalid")?;
    BirthMaterial::from_disk(wire).map(Some)
}

/// The creation entry of the database of this owner with the kept salt. The same bytes on
/// every run and on every device of the owner.
pub(crate) fn entry(
    material: &BirthMaterial,
    identity: &AuthorIdentity,
) -> Result<SignedEntry, String> {
    author_birth(&identity.signing_key, material.db_salt).map_err(|error| error.to_string())
}

/// The birth of the personal database of the node seed.
pub(crate) fn personal(
    seed: &[u8; 32],
    identity: &AuthorIdentity,
) -> Result<(SignedEntry, AcceptedMeta, EntryHash), String> {
    let entry = entry(&derived(seed), identity)?;
    if entry.header().database_id.to_hex() != crate::personal_identity::database_id(seed) {
        return Err("the node key is not the key of the node seed".into());
    }
    let hash = entry.id();
    let meta = AcceptedMeta::of(entry.clone(), true);
    Ok((entry, meta, hash))
}

/// The birth of a database this node made, from its kept salt.
pub(crate) fn owned(
    material: &BirthMaterial,
    database_id: &str,
    identity: &AuthorIdentity,
) -> Result<(SignedEntry, EntryHash), String> {
    let entry = entry(material, identity)?;
    if entry.header().database_id.to_hex() != database_id {
        return Err("the birth material is not the material of this database".into());
    }
    let hash = entry.id();
    Ok((entry, hash))
}

/// The row of the signed-log state that holds the birth of a database.
pub(crate) const BIRTH_ROW: &str = disk_format::kv::SIGNED_LOG_SHARE_BIRTH;

/// The birth a store holds in its signed-log state, if it holds one.
pub(crate) async fn persisted(
    store: &fold_db::fold_db_core::FoldDB,
) -> Result<Option<SignedEntry>, String> {
    let Some(bytes) = store
        .mutation_manager()
        .signed_log_row(BIRTH_ROW)
        .await
        .map_err(|error| {
            format!("the signed-log state of this database could not be read: {error}")
        })?
    else {
        return Ok(None);
    };
    SignedEntry::from_frame(&bytes)
        .map(Some)
        .map_err(|_| "the birth row of this database is not valid".into())
}
