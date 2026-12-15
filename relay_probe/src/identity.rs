//! Writer identities, database birth material, clocks and random ids.

use app_identity_crypto::{hex_lower, SigningKey};
use mutation_log::{database_id, DatabaseId, Hex32, NodeKey, StreamId};
use rand::RngCore;

/// One Ed25519 node identity.
#[derive(Clone)]
pub struct Actor {
    pub signing_key: SigningKey,
    pub node_key: NodeKey,
}

impl Actor {
    pub fn generate() -> Self {
        let signing_key = SigningKey::from_bytes(&random_32());
        let node_key = NodeKey::from_bytes(signing_key.verifying_key().to_bytes());
        Self {
            signing_key,
            node_key,
        }
    }

    pub fn node_key_hex(&self) -> String {
        self.node_key.to_hex()
    }
}

/// A device id is 32 random bytes shown as 64 lowercase hex characters.
pub fn new_device_id() -> StreamId {
    StreamId::from_bytes(random_32())
}

/// A database to create: its creation salt and the id the owner key and the salt give.
pub struct DbBirth {
    pub database_id: DatabaseId,
    pub db_salt: Hex32,
}

impl DbBirth {
    pub fn generate(owner: NodeKey) -> Self {
        let db_salt = Hex32::from_bytes(random_32());
        Self {
            database_id: database_id(&owner, &db_salt),
            db_salt,
        }
    }
}

pub fn random_32() -> [u8; 32] {
    let mut out = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut out);
    out
}

pub fn nonce_hex() -> String {
    hex_lower(&random_32())
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
