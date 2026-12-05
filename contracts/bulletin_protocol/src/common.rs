//! Exact opaque identities and lossless counters for the generic board.

use crate::{verifying_key, ContractError};
use serde::{Deserialize, Serialize};

/// Thirty-two bytes encoded as exactly 64 lowercase hexadecimal characters.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct Id([u8; 32]);

impl Id {
    /// Placeholder only; authorization and resource identities reject it.
    pub const ZERO: Self = Self([0; 32]);

    /// Construct from exact binary bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Read the exact binary bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Reject placeholder identities.
    pub fn check(self) -> Result<(), ContractError> {
        if self == Self::ZERO {
            return Err(ContractError::Invalid("id"));
        }
        Ok(())
    }
}

impl TryFrom<String> for Id {
    type Error = ContractError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ContractError::Encoding);
        }
        let mut bytes = [0; 32];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16)
                .map_err(|_| ContractError::Encoding)?;
        }
        Ok(Self(bytes))
    }
}

impl From<Id> for String {
    fn from(value: Id) -> Self {
        app_identity_crypto::hex_lower(&value.0)
    }
}

impl std::fmt::Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&app_identity_crypto::hex_lower(&self.0))
    }
}

/// Full unsigned counter encoded as a canonical decimal JSON string.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct U64(u64);

impl U64 {
    /// Read the integer without loss of precision.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for U64 {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl Serialize for U64 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for U64 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.is_empty()
            || (value.len() > 1 && value.starts_with('0'))
            || !value.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(serde::de::Error::custom(
                "expected canonical decimal u64 string",
            ));
        }
        value.parse().map(Self).map_err(serde::de::Error::custom)
    }
}

/// A service/environment, account incarnation and never-reused board generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    /// Authenticated service/environment identity, not a caller-selected URL.
    pub service_id: Id,
    /// Paid opaque tenant identity.
    pub account_id: Id,
    /// Never-reused incarnation of the account's quota authority.
    pub account_epoch: Id,
    /// Generic board identity; contains no application data semantics.
    pub board_id: Id,
    /// Never-reused board incarnation.
    pub board_epoch: Id,
}

impl Scope {
    /// Check all non-placeholder namespace components.
    pub fn check(self) -> Result<(), ContractError> {
        for id in [
            self.service_id,
            self.account_id,
            self.account_epoch,
            self.board_id,
            self.board_epoch,
        ] {
            id.check()?;
        }
        Ok(())
    }
}

/// Authenticated application plus its Ed25519 signing identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Actor {
    /// Registered app identity; never trusted from an unsigned header alone.
    pub app_id: Id,
    /// Raw canonical Ed25519 public-key bytes.
    pub signing_key: Id,
}

impl Actor {
    /// Validate app scope and canonical nonweak signing key.
    pub fn check(self) -> Result<(), ContractError> {
        self.app_id.check()?;
        verifying_key(self.signing_key)?;
        Ok(())
    }
}

/// One finite preallocated slot; v1 does not recycle its generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    /// Assigned opaque slot identity, not a freely mintable object key.
    pub slot_id: Id,
    /// Fixed allocation generation.
    pub generation: Id,
}

impl Slot {
    /// Reject placeholder allocation identities.
    pub fn check(self) -> Result<(), ContractError> {
        self.slot_id.check()?;
        self.generation.check()
    }
}
