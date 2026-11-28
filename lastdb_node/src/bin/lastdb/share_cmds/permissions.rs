//! Prepare and verify the owner authorization a relay can accept from any forwarder.
use std::path::Path;

use app_identity_crypto::{SigningKey, VerifyingKey};
use lastdb_node::offline_home::Directory;
use mutation_log::NodeKey;
use relay_protocol::permissions::{Id, PermissionUpdate, SignedUpdate};
use serde_json::json;

pub(super) fn sign(home: &Path, config: &Path, out: &Path) -> Result<(), String> {
    let bytes = std::fs::read(config).map_err(|e| format!("read permission configuration: {e}"))?;
    let update: PermissionUpdate = serde_json::from_slice(&bytes)
        .map_err(|e| format!("invalid permission configuration: {e}"))?;
    update.validate()?;
    let seed = Directory::open(home)
        .map_err(|e| e.to_string())?
        .identity_seed()?
        .ok_or("signing requires an initialized LastDB identity")?;
    let authority = SigningKey::from_bytes(&seed);
    let signed = update.signed(&authority)?;
    let encoded = serde_json::to_vec_pretty(&signed).map_err(|e| e.to_string())?;
    super::write_new_private_file(out, &encoded, "signed permission update")?;
    println!(
        "{}",
        json!({"signed": out, "owner_key": app_identity_crypto::hex_lower(authority.verifying_key().as_bytes())})
    );
    Ok(())
}

pub(super) fn verify(path: &Path, database_id: String, owner: &str) -> Result<(), String> {
    let database = Id::try_from(database_id).map_err(|e| e.to_string())?;
    let owner = NodeKey::from_hex(owner).map_err(|e| e.to_string())?;
    let authority = VerifyingKey::from_bytes(owner.as_bytes()).map_err(|e| e.to_string())?;
    let bytes = std::fs::read(path).map_err(|e| format!("read signed permission update: {e}"))?;
    let signed: SignedUpdate = serde_json::from_slice(&bytes)
        .map_err(|e| format!("invalid signed permission update: {e}"))?;
    signed.verify(&database, &authority)?;
    println!(
        "{}",
        json!({"database_id": database, "expected_revision": signed.update.expected_revision, "digest": signed.digest()?, "users": signed.update.users.len()})
    );
    Ok(())
}
