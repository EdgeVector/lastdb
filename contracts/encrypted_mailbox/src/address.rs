//! Object addresses and their object keys.

use crate::{ContractError, Hex32, DELIVER_KEY_PREFIX, MAILBOX_KEY_PREFIX};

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
