//! Pin the public provider address to this home before publishing any bytes.
//! A ready home can restart without resolving the address again. Its ready
//! marker independently binds the canonical bucket to the original snapshot.

use app_identity_crypto::{hex_lower, SigningKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

use super::super::{persist_new, write};

const FILE: &str = "direct-r2-target.json";
const INVALID: &str = "invalid private direct R2 target";

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::log_sync::direct_r2) struct TargetPin {
    cloudflare_account: String,
    binding_sha256: String,
}

impl TargetPin {
    pub(in crate::log_sync::direct_r2) fn bucket(&self) -> String {
        format!(
            "https://{}.r2.cloudflarestorage.com/lastdb-direct-sync-dev",
            self.cloudflare_account
        )
    }

    fn new(relay: &str, database: &str, key: &SigningKey, account: String) -> Result<Self, String> {
        write::validate_account(&account)?;
        // Keep the signer, database and private locator out of the file.
        let signer = hex_lower(&key.verifying_key().to_bytes());
        let scope =
            serde_json::to_vec(&(relay, database, signer, &account)).map_err(|_| INVALID)?;
        Ok(Self {
            cloudflare_account: account,
            binding_sha256: hex_lower(&Sha256::digest(scope)),
        })
    }
}

fn load(home: &Path) -> Result<Option<TargetPin>, String> {
    crate::offline_home::read_private_named(&home.join(FILE), 512, INVALID, INVALID)?
        .map(|raw| serde_json::from_slice(&raw).map_err(|_| INVALID.to_owned()))
        .transpose()
}

fn check_legacy_override(account: &str) -> Result<(), String> {
    if let Some(value) = std::env::var_os("LASTDB_DIRECT_R2_CF_ACCOUNT") {
        let value = value.to_str().ok_or(INVALID)?;
        write::validate_account(value)?;
        if value != account {
            return Err("configured DEV R2 account differs from the approved target".into());
        }
    }
    Ok(())
}

pub(in crate::log_sync::direct_r2) async fn resolve_target(
    home: &Path,
    relay: &str,
    database: &str,
    key: &SigningKey,
    ready: bool,
) -> Result<TargetPin, String> {
    let cached = load(home)?;
    if let Some(pin) = &cached {
        let expected = TargetPin::new(relay, database, key, pin.cloudflare_account.clone())?;
        if *pin != expected {
            return Err(INVALID.into());
        }
        check_legacy_override(&pin.cloudflare_account)?;
        if ready {
            return Ok(expected);
        }
    }
    let account = write::resolve_account(relay, database, key.clone()).await?;
    check_legacy_override(&account)?;
    let resolved = TargetPin::new(relay, database, key, account)?;
    if cached.as_ref().is_some_and(|prior| prior != &resolved) {
        return Err("DEV R2 target changed while publication was pending".into());
    }
    Ok(resolved)
}

pub(in crate::log_sync::direct_r2) fn pin_target(
    home: &Path,
    pin: &TargetPin,
) -> Result<(), String> {
    let path = home.join(FILE);
    if persist_new(&path, &hex_lower(&rand::random::<[u8; 32]>()), pin)? {
        return Ok(());
    }
    if load(home)?.as_ref() != Some(pin) {
        return Err(INVALID.into());
    }
    Ok(())
}
