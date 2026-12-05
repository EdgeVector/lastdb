//! Daily address derivation. The caller supplies the UTC day.

use sha2::{Digest, Sha256};

use crate::{
    validate_utc_day, ContractError, Hex32, NodeKey, ADDRESS_SEPARATOR, DELIVER_ADDRESS_DOMAIN,
    DELIVER_KEY_PREFIX, MAILBOX_ADDRESS_DOMAIN, MAILBOX_KEY_PREFIX,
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

/// Mailbox address for one receiver, one secret, and one UTC day.
pub fn mailbox_address(
    receiver: &NodeKey,
    secret: &[u8; 32],
    utc_day: &str,
) -> Result<ObjectAddress, ContractError> {
    derive(MAILBOX_ADDRESS_DOMAIN, receiver.as_bytes(), secret, utc_day)
}

/// Deliver address for one publisher, one secret, and one UTC day.
pub fn deliver_address(
    publisher: &NodeKey,
    secret: &[u8; 32],
    utc_day: &str,
) -> Result<ObjectAddress, ContractError> {
    derive(
        DELIVER_ADDRESS_DOMAIN,
        publisher.as_bytes(),
        secret,
        utc_day,
    )
}

fn derive(
    domain: &[u8],
    public_key: &[u8; 32],
    secret: &[u8; 32],
    utc_day: &str,
) -> Result<ObjectAddress, ContractError> {
    validate_utc_day(utc_day)?;
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update([ADDRESS_SEPARATOR]);
    hasher.update(public_key);
    hasher.update(secret);
    hasher.update(utc_day.as_bytes());
    Ok(ObjectAddress::from_digest(hasher.finalize().into()))
}
