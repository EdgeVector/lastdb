//! Birth material for databases this node minted.
//!
//! A database id is the verifying key of a key made at creation. That key
//! signs `owner ‖ db_salt` once and is then dropped. The signature and salt are
//! kept here so the signed birth entry can be authored later. The entry is a
//! pure function of this file and the device id, so authoring it again yields
//! the same bytes and never equivocates against a copy already on a relay.
//!
//! Every shared database this node creates has a birth. A create without a key
//! picks a random database key and salt. A create with an `Idempotency-Key`
//! derives both from the node seed and the key ([`keyed`]) and authors the birth
//! at a fixed time, so a retry, or another device of the owner with the same key,
//! makes the same database and the same birth bytes. Only a device that joins a
//! database by id has no birth material; it takes the birth from the relay.

use app_identity_crypto::SigningKey;
use hkdf::Hkdf;
use mutation_log::{
    author_birth, birth_proof_for, encode_signature_b64url, AcceptedMeta, AuthorCtx, DatabaseId,
    DatabasePolicy, DeviceId, EntryHash, Hex32, NodeKey, SignedEntry,
};
use sha2::Sha256;

use crate::author_identity::AuthorIdentity;
use crate::profile::private_fs as disk;

const LIMIT: usize = 4096;
/// The `info` of the birth device of a shared database is this prefix and the
/// 64 hex characters of the database id.
const OWNED_BIRTH_DEVICE_PREFIX: &[u8] = disk_format::crypto::OWNED_BIRTH_DEVICE_PREFIX;
/// The `info` of the snapshot device of a shared database is this prefix and the
/// 64 hex characters of the database id. The key material is the birth device.
const OWNED_SNAPSHOT_DEVICE_PREFIX: &[u8] = disk_format::crypto::OWNED_SNAPSHOT_DEVICE_PREFIX;
/// The `info` of the database key of a keyed create is this prefix and the key.
const KEYED_SEED_PREFIX: &[u8] = disk_format::crypto::KEYED_SEED_PREFIX;
/// The `info` of the birth salt of a keyed create is this prefix and the key.
const KEYED_SALT_PREFIX: &[u8] = disk_format::crypto::KEYED_SALT_PREFIX;
/// The longest create key, in bytes.
pub(crate) const MAX_CREATE_KEY: usize = lastdb_api::limits::MAX_CREATE_IDEMPOTENCY_KEY_BYTES;

/// The database key seed and birth salt of a create with a retry key.
pub(crate) struct Keyed {
    pub seed: zeroize::Zeroizing<[u8; 32]>,
    pub salt: [u8; 32],
}

fn expand(node_seed: &[u8; 32], prefix: &[u8], key: &[u8], out: &mut [u8; 32]) {
    Hkdf::<Sha256>::new(None, node_seed)
        .expand(&[prefix, key].concat(), out)
        .expect("32 bytes is a valid HKDF-SHA256 output length");
}

/// The database key seed and birth salt of the shared database that a create
/// with the retry key `key` makes. Both come from the node seed, so every device
/// of the owner derives the same database for the same key.
pub(crate) fn keyed(node_seed: &[u8; 32], key: &str, policy: DatabasePolicy) -> Keyed {
    // Retry keys contain visible ASCII. A zero byte gives multi-writer creates a
    // disjoint key derivation and keeps publisher databases on their original IDs.
    let scoped = (!policy.is_publisher()).then(|| [b"\0".as_slice(), key.as_bytes()].concat());
    let key = scoped.as_deref().unwrap_or(key.as_bytes());
    let mut seed = zeroize::Zeroizing::new([0u8; 32]);
    expand(node_seed, KEYED_SEED_PREFIX, key, &mut seed);
    let mut salt = [0u8; 32];
    expand(node_seed, KEYED_SALT_PREFIX, key, &mut salt);
    Keyed { seed, salt }
}

pub(crate) struct BirthMaterial {
    db_salt: Hex32,
    birth_signature: String,
    authored_at_ms: u64,
    policy: DatabasePolicy,
}

impl BirthMaterial {
    fn to_disk(&self) -> disk_format::dto_sync::BirthMaterialFile {
        let Self {
            db_salt,
            birth_signature,
            authored_at_ms,
            policy,
        } = self;
        disk_format::dto_sync::BirthMaterialFile {
            db_salt: db_salt.to_hex(),
            birth_signature: birth_signature.clone(),
            authored_at_ms: *authored_at_ms,
            policy: match policy {
                DatabasePolicy::Publisher => disk_format::dto_sync::BirthPolicy::Publisher,
                DatabasePolicy::MultiWriter => disk_format::dto_sync::BirthPolicy::MultiWriter,
            },
        }
    }

    fn from_disk(file: disk_format::dto_sync::BirthMaterialFile) -> Result<Self, String> {
        let disk_format::dto_sync::BirthMaterialFile {
            db_salt,
            birth_signature,
            authored_at_ms,
            policy,
        } = file;
        Ok(Self {
            db_salt: Hex32::from_hex(&db_salt).map_err(|_| "birth material is invalid")?,
            birth_signature,
            authored_at_ms,
            policy: match policy {
                disk_format::dto_sync::BirthPolicy::Publisher => DatabasePolicy::Publisher,
                disk_format::dto_sync::BirthPolicy::MultiWriter => DatabasePolicy::MultiWriter,
            },
        })
    }
}

fn path(home: &std::path::Path, database_id: &str) -> std::path::PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(disk_format::layout::LOG_SYNC_BIRTH_FILE)
}

/// Record birth material for a database just minted from `db_seed`. A keyed
/// create passes its derived salt: the birth is then authored at time 0, as the
/// personal birth is, so every device signs the same bytes. Otherwise the salt
/// is random and the birth is authored now.
pub(crate) fn mint(
    home: &std::path::Path,
    database_id: &str,
    owner: [u8; 32],
    db_seed: &[u8; 32],
    keyed_salt: Option<[u8; 32]>,
    policy: DatabasePolicy,
) -> Result<(), String> {
    let db_key = SigningKey::from_bytes(db_seed);
    if app_identity_crypto::hex_lower(&db_key.verifying_key().to_bytes()) != database_id {
        return Err("birth key does not match the database id".into());
    }
    let (salt, authored_at_ms) = if let Some(salt) = keyed_salt {
        (salt, 0)
    } else {
        let mut salt = [0u8; 32];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut salt);
        (salt, fold_db::clock::unix_millis())
    };
    let db_salt = Hex32::from_bytes(salt);
    let proof = birth_proof_for(NodeKey::from_bytes(owner), db_salt, policy);
    let material = BirthMaterial {
        db_salt,
        birth_signature: encode_signature_b64url(&app_identity_crypto::sign(&db_key, &proof)),
        authored_at_ms,
        policy,
    };
    let bytes =
        serde_json::to_vec(&material.to_disk()).map_err(|_| "cannot encode birth material")?;
    disk::write_private(&path(home, database_id), &bytes)
        .map_err(|_| "cannot write birth material".into())
}

/// The birth material of the personal database. Every part comes from the node
/// seed, so every device of the owner signs the same birth and nothing is kept
/// on disk. The birth is authored at a fixed time for the same reason.
pub(crate) fn derived(node_seed: &[u8; 32]) -> BirthMaterial {
    let db_key = SigningKey::from_bytes(&crate::personal_identity::database_key_seed(node_seed));
    let db_salt = Hex32::from_bytes(crate::personal_identity::birth_salt(node_seed));
    let owner = NodeKey::from_bytes(SigningKey::from_bytes(node_seed).verifying_key().to_bytes());
    let proof = birth_proof_for(owner, db_salt, DatabasePolicy::Publisher);
    BirthMaterial {
        db_salt,
        birth_signature: encode_signature_b64url(&app_identity_crypto::sign(&db_key, &proof)),
        authored_at_ms: 0,
        policy: DatabasePolicy::Publisher,
    }
}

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

/// The signed birth entry (`writer_seq` 1) for this node's device stream.
pub(crate) fn entry(
    material: &BirthMaterial,
    ctx: &AuthorCtx,
    identity: &AuthorIdentity,
) -> Result<SignedEntry, String> {
    let ctx = AuthorCtx {
        authored_at_ms: material.authored_at_ms,
        ..ctx.clone()
    };
    author_birth(
        &ctx,
        &identity.signing_key,
        identity.node_key,
        material.db_salt,
        material.birth_signature.clone(),
        material.policy,
    )
    .map_err(|error| error.to_string())
}

/// The birth entry of the personal database of the node with this seed, as an
/// accepted entry, and its hash. It is the same on every device.
pub(crate) fn personal(
    seed: &[u8; 32],
    identity: &AuthorIdentity,
) -> Result<(SignedEntry, AcceptedMeta, EntryHash), String> {
    let database = DatabaseId::from_hex(&crate::personal_identity::database_id(seed))
        .map_err(|_| "database id is not hex")?;
    let birth_ctx = AuthorCtx {
        database_id: database,
        node_key: identity.node_key,
        device_id: DeviceId::from_bytes(crate::personal_identity::birth_device(seed)),
        stream_head: None,
        seen_heads: Vec::new(),
        seen_lamports: Vec::new(),
        authored_at_ms: 0,
    };
    let entry = entry(&derived(seed), &birth_ctx, identity)?;
    let hash = mutation_log::entry_hash(&entry).map_err(|e| e.to_string())?;
    let meta = AcceptedMeta::of(entry.clone(), true);
    Ok((entry, meta, hash))
}

/// The device id of the stream that holds only the birth of a shared database
/// this node owns. The data stream of each device starts at its own first entry,
/// so the birth needs a stream of its own. It comes from the node seed and the
/// database id, so every device of the owner names the same stream.
pub(crate) fn owned_birth_device(node_seed: &[u8; 32], database_id: &str) -> DeviceId {
    let mut out = [0u8; 32];
    Hkdf::<Sha256>::new(None, node_seed)
        .expand(
            &[OWNED_BIRTH_DEVICE_PREFIX, database_id.as_bytes()].concat(),
            &mut out,
        )
        .expect("32 bytes is a valid HKDF-SHA256 output length");
    DeviceId::from_bytes(out)
}

/// The device id of the stream that holds the `snapshot` entries of a shared database.
/// The owner's devices publish the one snapshot of the database on it, and the relay
/// drops older snapshot entries there, so it must not be the birth stream: a trim that
/// reaches the birth is refused. It comes from the birth device, which comes from the
/// node seed and the database id, so every owner device names the same stream, and a
/// member, which holds the birth but not the seed, names it too.
pub(crate) fn shared_snapshot_device(birth_device: DeviceId, database_id: &str) -> DeviceId {
    let mut out = [0u8; 32];
    Hkdf::<Sha256>::new(None, birth_device.as_bytes())
        .expand(
            &[OWNED_SNAPSHOT_DEVICE_PREFIX, database_id.as_bytes()].concat(),
            &mut out,
        )
        .expect("32 bytes is a valid HKDF-SHA256 output length");
    DeviceId::from_bytes(out)
}

/// The signed birth of a shared database this node minted, on its birth device,
/// and its hash. The entry is a pure function of the birth material and the
/// seed, so it is the same each time.
pub(crate) fn owned(
    material: &BirthMaterial,
    node_seed: &[u8; 32],
    database_id: &str,
    identity: &AuthorIdentity,
) -> Result<(SignedEntry, EntryHash), String> {
    let ctx = AuthorCtx {
        database_id: DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?,
        node_key: identity.node_key,
        device_id: owned_birth_device(node_seed, database_id),
        stream_head: None,
        seen_heads: Vec::new(),
        seen_lamports: Vec::new(),
        authored_at_ms: material.authored_at_ms,
    };
    let entry = entry(material, &ctx, identity)?;
    let hash = mutation_log::entry_hash(&entry).map_err(|e| e.to_string())?;
    Ok((entry, hash))
}
