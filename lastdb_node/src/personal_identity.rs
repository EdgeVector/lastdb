//! Birth identity of the personal database, derived from the node seed.
//!
//! The node seed is the 32 bytes behind the recovery phrase. Every device of
//! one owner has the same seed, so everything here is the same on every device
//! and is known from the phrase alone:
//!
//! - the salt of the creation of the personal database, so every device signs
//!   the same creation;
//! - the id of the personal database, which is the id of the owner key and
//!   that salt.
//!
//! The device id of a running node is not here. It is random, made once per
//! installation, and names the stream that installation signs.

use mutation_log::{Hex32, NodeKey};

/// Which database of the owner the creation salt is for: the personal database.
const PERSONAL: &[u8] = disk_format::crypto::PERSONAL_SALT_CONTEXT;

/// The salt of the creation of the personal database.
pub(crate) fn creation_salt(node_seed: &[u8; 32]) -> [u8; 32] {
    fold_db::crypto::unified::database_salt(node_seed, PERSONAL)
}

/// The 64-hex id of the personal database.
pub(crate) fn database_id(node_seed: &[u8; 32]) -> String {
    let owner = app_identity_crypto::SigningKey::from_bytes(node_seed);
    mutation_log::database_id(
        &NodeKey::from_bytes(owner.verifying_key().to_bytes()),
        &Hex32::from_bytes(creation_salt(node_seed)),
    )
    .to_hex()
}
