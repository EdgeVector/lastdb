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

/// The one signing preimage selector shared by node clients and both relay implementations.
/// Preserve the established v1 signing bytes, and refuse unknown routes.
pub fn signing_input(
    path: &str,
    node_key: &str,
    database_id: &str,
    device_id: &str,
    body_hash: &str,
    issued_at: &str,
    nonce: &str,
) -> Result<(&'static str, String), &'static str> {
    if let Some(route) = ControlRoute::from_path(path) {
        let address = RequestAddress {
            node_key: node_key.to_owned().try_into().map_err(|_| "node_key")?,
            database_id: database_id
                .to_owned()
                .try_into()
                .map_err(|_| "database_id")?,
            device_id: device_id.to_owned().try_into().map_err(|_| "device_id")?,
            issued_at: issued_at.to_owned().try_into().map_err(|_| "issued_at")?,
            nonce: nonce.to_owned().try_into().map_err(|_| "nonce")?,
        };
        let digest = body_hash.to_owned().try_into().map_err(|_| "body")?;
        return Ok((VERSION, route.signed_message(&address, &digest)));
    }
    crate::Route::from_path(path).ok_or("request.route")?;
    Ok((
        crate::PROTOCOL,
        crate::signed_message(path, node_key, database_id, body_hash, issued_at, nonce),
    ))
}

/// A typed request the common signed HTTP client can send to a control endpoint.
pub trait ControlRequest: Serialize {
    type Reply: serde::de::DeserializeOwned;
    const ROUTE: ControlRoute;
    fn database(&self) -> &Id;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RegisteredDatabase {
    pub database_id: Id,
    pub authority: Id,
}

macro_rules! control {
    ($request:ty, $reply:ty, $route:ident, $this:ident, $db:expr) => {
        impl ControlRequest for $request {
            type Reply = $reply;
            const ROUTE: ControlRoute = ControlRoute::$route;
            fn database(&$this) -> &Id { $db }
        }
    };
}

control!(
    RegisterDatabase,
    RegisteredDatabase,
    Register,
    self,
    &self.database_id
);
control!(
    super::SignedUpdate,
    UpdateReceipt,
    Apply,
    self,
    &self.update.database_id
);
control!(
    RenewPermissions,
    RenewalReceipt,
    Renew,
    self,
    &self.database_id
);
control!(
    CurrentAccess,
    AccessReceipt,
    CurrentAccess,
    self,
    &self.database_id
);

#[must_use]
pub fn version_for_path(path: &str) -> &'static str {
    if ControlRoute::from_path(path).is_some() {
        VERSION
    } else {
        crate::PROTOCOL
    }
}
