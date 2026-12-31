//! Confirm that the service holds the signed creation of a database.
//!
//! Enrollment sends the creation before its first upload, because the service admits every
//! other request by the owner that the creation names. A repeat is confirmed too.

use mutation_log::{verify_creation, DatabaseId, SignedEntry};
use serde::{Deserialize, Serialize};

use super::hex;

/// Exact path for a signed POST by the owner to create or confirm one database.
pub const CLOUD_LOG_CREATE_PATH: &str = relay_protocol::relay_path!("cloud-log/create");

/// Create the database that `creation` names, or confirm that the service already holds it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogCreate {
    pub database_id: String,
    /// The signed creation of the database, its frame in base64url without padding.
    pub creation: SignedEntry,
}

/// The service holds the signed creation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudLogCreated {
    pub database_id: String,
    /// The entry id of the creation that the service holds.
    pub creation_id: String,
    /// False when the service held it before this request.
    pub created: bool,
}

impl CloudLogCreate {
    /// # Errors
    /// Refuses another signed scope, and an entry that is not the creation of this database by
    /// `signer`, the key that signed the request.
    pub fn validate(&self, signed_scope: &str, signer: &str) -> Result<(), String> {
        if hex(&self.database_id)? != signed_scope {
            return Err("cloud log creation disagrees with its signed scope".into());
        }
        let database = DatabaseId::from_hex(&self.database_id)
            .map_err(|_| "cloud log creation names no database")?;
        let verified = verify_creation(&database, &self.creation)?;
        if verified.owner.to_hex() != signer {
            return Err("cloud log creation belongs to another owner".into());
        }
        Ok(())
    }
}

impl CloudLogCreated {
    /// # Errors
    /// Refuses an answer about another database or another creation.
    pub fn validate(&self, request: &CloudLogCreate) -> Result<(), String> {
        if self.database_id != request.database_id
            || self.creation_id != request.creation.id().to_hex()
        {
            return Err("the service confirmed another database creation".into());
        }
        Ok(())
    }
}
