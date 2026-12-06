//! Fixed address derivation. The address does not include a day.

use sha2::{Digest, Sha256};

use crate::{
    ContractError, Hex32, NodeKey, ADDRESS_SEPARATOR, DELIVER_ADDRESS_DOMAIN, DELIVER_KEY_PREFIX,
    INVITE_REQUEST_DOMAIN, INVITE_RESPONSE_DOMAIN, MAILBOX_ADDRESS_DOMAIN, MAILBOX_KEY_PREFIX,
};

/// SHA-256 address of one object, lowercase hex on the wire and in object headers.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct ObjectAddress(Hex32);

impl ObjectAddress {
    /// Parse 64 lowercase hex characters.
    pub fn parse(hex: &str) -> Result<Self, ContractError> {
        Hex32::from_hex(hex)
            .map(Self)
            .map_err(|_| ContractError::Invalid("address"))
    }

    /// Lowercase hex, 64 characters.
    #[must_use]
    pub fn hex(self) -> String {
        self.0.to_hex()
    }

    /// R2 key `m/<hex>`.
    #[must_use]
    pub fn mailbox_key(self) -> String {
        format!("{MAILBOX_KEY_PREFIX}{}", self.hex())
    }

    /// R2 key `d/<hex>`.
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

/// Fixed mailbox address for one receiver and one per-contact secret.
///
/// The secret is 32 bytes. The receiver mints it and sends it to that one
/// contact in the contact link. The address mixes the receiver's Ed25519 key
/// and is not the raw key.
#[must_use]
pub fn mailbox_address(receiver: &NodeKey, secret: &[u8; 32]) -> ObjectAddress {
    derive(MAILBOX_ADDRESS_DOMAIN, receiver.as_bytes(), secret)
}

/// Fixed deliver address for one publisher and one secret.
///
/// The domain differs from the mailbox domain, so the two addresses cannot collide.
/// The secret is 32 bytes.
#[must_use]
pub fn deliver_address(publisher: &NodeKey, secret: &[u8; 32]) -> ObjectAddress {
    derive(DELIVER_ADDRESS_DOMAIN, publisher.as_bytes(), secret)
}

/// Invite request address. It uses the invite secret and no public key.
///
/// The object lives at `m/<hex>`. The domain keeps it distinct from the
/// response address and from a mailbox or deliver address.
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
