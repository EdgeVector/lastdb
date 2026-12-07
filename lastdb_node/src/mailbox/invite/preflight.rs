//! Read-only registry preflight before `redeem` spends a single-use invite voucher.

use std::path::Path;

use app_identity_crypto::SigningKey;
use disk_format::dto_home::{DatabaseRegistryFile, RegistryReadKeyFile};
use encrypted_mailbox::{InviteToken, Signed};
use serde::Deserialize;
use zeroize::Zeroizing;

use crate::profile::private_fs;

use super::token::node_key;

const REGISTRY_LIMIT: usize = 1024 * 1024;

#[derive(Deserialize)]
struct FormatHeader {
    format: u32,
}

/// Outcome of checking `<home>/databases/registry.json` before spending a voucher.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinPreflight {
    /// The database is not yet registered on this home; safe to proceed.
    NotRegistered,
    /// The database is already registered on this home under the invite's owner with `key_hex`.
    ///
    /// A repeat run of an already-completed invite token short-circuits without touching the
    /// network, while a fresh invite token for the same database/owner proceeds to obtain the
    /// new grant (renewing expired access or upgrading the role).
    RegisteredGiven {
        /// Lowercase 64-hex content read key recorded in `registry.json`.
        key_hex: Zeroizing<String>,
    },
}

/// Inspect `<home>/databases/registry.json` (read-only if present) and node identity
/// before spending a single-use invite voucher.
pub fn preflight_join_target(
    home: &Path,
    node_seed: &[u8; 32],
    token: &Signed<InviteToken>,
) -> Result<JoinPreflight, String> {
    let db_hex = token.body.database_id.to_hex();
    let owner_hex = token.signer.to_hex();
    if crate::personal_identity::database_id(node_seed) == db_hex {
        return Err(format!("database {db_hex} is already owned by this node"));
    }
    let path = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(disk_format::layout::REGISTRY_FILE);
    if let Some(bytes) = private_fs::read_limited(&path, REGISTRY_LIMIT)
        .map_err(|error| format!("read database registry: {error}"))?
    {
        let header: FormatHeader = serde_json::from_slice(&bytes)
            .map_err(|error| format!("invalid database registry: {error}"))?;
        if header.format != disk_format::versions::REGISTRY_FORMAT {
            return Err("unsupported database registry format".into());
        }
        let registry: DatabaseRegistryFile = serde_json::from_slice(&bytes)
            .map_err(|error| format!("invalid database registry: {error}"))?;
        if let Some(existing) = registry.databases.iter().find(|row| row.id == db_hex) {
            return match &existing.read_key {
                RegistryReadKeyFile::Derived => {
                    Err(format!("database {db_hex} is already owned by this node"))
                }
                RegistryReadKeyFile::Given { key, owner, .. } if owner == &owner_hex => {
                    Ok(JoinPreflight::RegisteredGiven {
                        key_hex: Zeroizing::new(key.clone()),
                    })
                }
                RegistryReadKeyFile::Given { owner, .. } => Err(format!(
                    "database {db_hex} is already registered under another owner ({owner})"
                )),
            };
        }
    }
    let joiner_key = node_key(&SigningKey::from_bytes(node_seed));
    if joiner_key == token.signer {
        return Err(
            "cannot redeem an invite on the owner home that issued it; pass --data-dir for a separate home"
                .into(),
        );
    }
    Ok(JoinPreflight::NotRegistered)
}
