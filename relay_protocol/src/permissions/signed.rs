//! Transport-independent owner signature on a complete permission update.
use app_identity_crypto::{hex_lower, sign, verify, SigningKey, VerifyingKey};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};

use super::PermissionUpdate;

const DOMAIN: &[u8] = b"LastDB relay permissions.apply v2\0";

/// A forwardable, owner-signed update. A relay gets the trusted authority key from its
/// database registration. The signature covers the database, expected revision and every row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedUpdate {
    pub update: PermissionUpdate,
    pub signature: String,
}

impl PermissionUpdate {
    /// Sign the validated, deterministically encoded body under the relay update domain.
    pub fn signed(self, owner: &SigningKey) -> Result<SignedUpdate, &'static str> {
        let signature = URL_SAFE_NO_PAD.encode(sign(owner, &self.signing_bytes()?));
        Ok(SignedUpdate {
            update: self,
            signature,
        })
    }

    fn signing_bytes(&self) -> Result<Vec<u8>, &'static str> {
        self.validate()?;
        let mut bytes = DOMAIN.to_vec();
        serde_json::to_writer(&mut bytes, self).map_err(|_| "invalid permission update")?;
        Ok(bytes)
    }
}

impl SignedUpdate {
    /// Verify against the registered owner, including the expected database binding.
    pub fn verify(
        &self,
        database: &super::Id,
        authority: &VerifyingKey,
    ) -> Result<(), &'static str> {
        if &self.update.database_id != database || authority.is_weak() {
            return Err("invalid database authority");
        }
        let raw: [u8; 64] = URL_SAFE_NO_PAD
            .decode(&self.signature)
            .ok()
            .and_then(|v| v.try_into().ok())
            .ok_or("invalid permission signature")?;
        verify(authority, &raw, &self.update.signing_bytes()?)
            .map_err(|_| "invalid permission signature")
    }

    /// Verify using the raw node public key stored on the database's control record.
    pub fn verify_owner(&self, database: &super::Id, key: &[u8; 32]) -> Result<(), &'static str> {
        let authority = VerifyingKey::from_bytes(key).map_err(|_| "invalid database authority")?;
        self.verify(database, &authority)
    }

    /// SHA-256 of the normalized signed payload names the retry receipt. Signatures are verified
    /// independently on every submission before consulting a receipt.
    pub fn digest(&self) -> Result<String, &'static str> {
        use sha2::{Digest as _, Sha256};
        Ok(hex_lower(&Sha256::digest(self.update.signing_bytes()?)))
    }
}
