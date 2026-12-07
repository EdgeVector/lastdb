//! Fixed address derivation. The address does not include a day.

use sha2::{Digest, Sha256};

use crate::{
    ContractError, Hex32, NodeKey, ADDRESS_SEPARATOR, DELIVER_ADDRESS_DOMAIN, DELIVER_KEY_PREFIX,
    INVITE_REQUEST_DOMAIN, INVITE_RESPONSE_DOMAIN, MAILBOX_KEY_PREFIX,
};

/// SHA-256 address of one object, lowercase hex on the wire and in object headers.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct ObjectAddress(Hex32);

impl ObjectAddress {
    /// Parse 64 lowercase hex characters. All zeros are rejected.
    pub fn parse(hex: &str) -> Result<Self, ContractError> {
        let raw = Hex32::from_hex(hex).map_err(|_| ContractError::Invalid("address"))?;
        if raw == Hex32::ZERO {
            return Err(ContractError::Invalid("address"));
        }
        Ok(Self(raw))
    }

    /// Whether the address is all zero bytes.
    #[must_use]
    pub fn is_zero(self) -> bool {
        self.0 == Hex32::ZERO
    }

    /// Lowercase hex, 64 characters.
    #[must_use]
    pub fn hex(self) -> String {
        self.0.to_hex()
    }

    /// Object key `m/<hex>`.
    #[must_use]
    pub fn mailbox_key(self) -> String {
        format!("{MAILBOX_KEY_PREFIX}{}", self.hex())
    }

    /// Object key `d/<hex>`.
    #[must_use]
    pub fn deliver_key(self) -> String {
        format!("{DELIVER_KEY_PREFIX}{}", self.hex())
    }

    /// Raw SHA-256 digest.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }

    pub(crate) fn from_digest(bytes: [u8; 32]) -> Self {
        Self(Hex32::from_bytes(bytes))
    }
}

impl std::fmt::Debug for ObjectAddress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.hex())
    }
}

impl std::fmt::Display for ObjectAddress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.hex())
    }
}

/// Fixed deliver address for one publisher and one secret.
///
/// The domain differs from the invite domains, so those addresses cannot collide.
/// The secret is 32 bytes.
#[must_use]
pub fn deliver_address(publisher: &NodeKey, secret: &[u8; 32]) -> ObjectAddress {
    derive(DELIVER_ADDRESS_DOMAIN, publisher.as_bytes(), secret)
}

/// Invite request address. It uses the invite secret and no public key.
///
/// The object lives at `m/<hex>`. The domain keeps it distinct from the
/// response address and from a deliver address.
#[must_use]
pub fn invite_request_address(secret: &[u8; 32]) -> ObjectAddress {
    derive_secret(INVITE_REQUEST_DOMAIN, secret)
}

/// Invite response address. Same secret as [`invite_request_address`], other domain.
#[must_use]
pub fn invite_response_address(secret: &[u8; 32]) -> ObjectAddress {
    derive_secret(INVITE_RESPONSE_DOMAIN, secret)
}

fn derive(domain: &[u8], public_key: &[u8; 32], secret: &[u8; 32]) -> ObjectAddress {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update([ADDRESS_SEPARATOR]);
    hasher.update(public_key);
    hasher.update(secret);
    ObjectAddress::from_digest(hasher.finalize().into())
}

fn derive_secret(domain: &[u8], secret: &[u8; 32]) -> ObjectAddress {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update([ADDRESS_SEPARATOR]);
    hasher.update(secret);
    ObjectAddress::from_digest(hasher.finalize().into())
}
