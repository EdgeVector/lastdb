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

/// Send a scoped request using the selected home's existing cloud relay and node signer.
pub(super) fn relay(
    home: &Path,
    action: &super::super::RelayPermissionsCommand,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(send(home, action))
}

async fn send(home: &Path, action: &super::super::RelayPermissionsCommand) -> Result<(), String> {
    use super::super::RelayPermissionsCommand as Action;
    use relay_protocol::permissions::request::{CurrentAccess, RegisterDatabase, RenewPermissions};
    let client = lastdb_node::cloud::permission_client(home)?;
    match action {
        Action::Register { birth } => {
            let bytes = std::fs::read(birth).map_err(|e| format!("read signed birth: {e}"))?;
            let entry: mutation_log::SignedEntry =
                serde_json::from_slice(&bytes).map_err(|e| format!("invalid signed birth: {e}"))?;
            let db = entry.header().database_id;
            mutation_log::verify_birth(&db, &entry)?;
            let mutation_log::SignedEntry::Birth { body, .. } = entry else {
                return Err("expected a signed birth entry".into());
            };
            let request = RegisterDatabase {
                database_id: db.to_hex().try_into().map_err(|_| "invalid database ID")?,
                db_salt: body
                    .db_salt
                    .to_hex()
                    .try_into()
                    .map_err(|_| "invalid database salt")?,
                birth_signature: body.birth_signature,
            };
            print_reply(&client.permissions(&request).await?)
        }
        Action::Apply { signed } => {
            let bytes =
                std::fs::read(signed).map_err(|e| format!("read signed permission update: {e}"))?;
            let request: SignedUpdate = serde_json::from_slice(&bytes)
                .map_err(|e| format!("invalid signed permission update: {e}"))?;
            request.update.validate()?;
            print_reply(&client.permissions(&request).await?)
        }
        Action::Current { database_id } | Action::Renew { database_id } => {
            let database_id = Id::try_from(database_id.clone()).map_err(|e| e.to_string())?;
            let current = client
                .permissions(&CurrentAccess {
                    database_id: database_id.clone(),
                })
                .await?;
            if matches!(action, Action::Current { .. }) {
                return print_reply(&current);
            }
            let request = RenewPermissions {
                database_id,
                policy_revision: current.policy_revision,
                observed_active_until: current
                    .active_until
                    .ok_or("this grant has no renewable deadline")?,
            };
            print_reply(&client.permissions(&request).await?)
        }
    }
}

fn print_reply(reply: &impl serde::Serialize) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(reply).map_err(|e| e.to_string())?
    );
    Ok(())
}
