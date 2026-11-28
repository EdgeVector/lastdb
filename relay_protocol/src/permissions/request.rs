//! Signed HTTP control requests for a scoped database. Body data is signed byte-for-byte.
use cloud_backup_protocol::{DecimalU64, Digest, Id};
use serde::{Deserialize, Serialize};

use super::Instant;

/// Wire version for requests carrying a signed device and a database/resource scope.
pub const VERSION: &str = "2";

/// The path fixes the operation and permission scope of the signed POST.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlRoute {
    Register,
    Apply,
    Renew,
    CurrentAccess,
}

impl ControlRoute {
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::Register => "/relay/v2/databases/register",
            Self::Apply => "/relay/v2/permissions/apply",
            Self::Renew => "/relay/v2/permissions/renew",
            Self::CurrentAccess => "/relay/v2/permissions/current",
        }
    }

    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        [
            Self::Register,
            Self::Apply,
            Self::Renew,
            Self::CurrentAccess,
        ]
        .into_iter()
        .find(|route| route.path() == path)
    }

    /// A control request has database scope. The reserved empty resource field in the signing
    /// preimage distinguishes it from a data transfer targeting one exact resource.
    #[must_use]
    pub fn signed_message(self, address: &RequestAddress, body_hash: &Digest) -> String {
        format!(
            "POST\n{}\n{VERSION}\n{}\n{}\n\n{}\n{}\n{}\n{}",
            self.path(),
            address.node_key.as_str(),
            address.database_id.as_str(),
            address.device_id.as_str(),
            body_hash.as_str(),
            address.issued_at.get(),
            address.nonce.as_str()
        )
    }
}

/// Parsed canonical fields shared by the node signer and relay verifier.
#[derive(Debug)]
pub struct RequestAddress {
    pub node_key: Id,
    pub database_id: Id,
    pub device_id: Id,
    pub issued_at: DecimalU64,
    pub nonce: Id,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterDatabase {
    pub database_id: Id,
    /// Existing database-key signature over the owner's node key and database salt.
    pub db_salt: Id,
    pub birth_signature: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenewPermissions {
    pub database_id: Id,
    pub policy_revision: DecimalU64,
    pub observed_active_until: Instant,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UpdateReceipt {
    pub revision: DecimalU64,
    pub digest: Digest,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RenewalReceipt {
    pub policy_revision: DecimalU64,
    pub active_until: Instant,
}

/// Discover the authenticated node's live scopes within one known database.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CurrentAccess {
    pub database_id: Id,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AccessReceipt {
    pub policy_revision: DecimalU64,
    pub fetch: Vec<Id>,
    pub push: Vec<Id>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_until: Option<Instant>,
}
