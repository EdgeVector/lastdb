//! Lossless counters and shared database/stream identities.

use crate::{ContractError, DatabaseId, DeviceId, EntryHash, Hex32, NodeKey};
use serde::{Deserialize, Serialize};

/// Unsigned 64-bit integer encoded as a canonical decimal JSON string, never a JSON number.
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

impl std::fmt::Display for U64 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for U64 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for U64 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = String::deserialize(d)?;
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

/// Paid storage owner, database and immutable replication generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    /// Opaque ExeMem account identifier; contains no credential.
    pub account_id: Hex32,
    /// Account-ledger incarnation, shared across that account's databases.
    pub account_epoch: Hex32,
    /// Self-certifying database identity, unchanged by transport migration.
    pub database_id: DatabaseId,
    /// Unique owner-authorized transport generation, never reused after retirement.
    pub epoch: Hex32,
}

impl Scope {
    /// Reject placeholder identities before authorization or allocation.
    pub fn check(&self) -> Result<(), ContractError> {
        if [
            self.account_id,
            self.account_epoch,
            self.database_id,
            self.epoch,
        ]
        .contains(&Hex32::ZERO)
        {
            return Err(ContractError::Invalid("scope"));
        }
        Ok(())
    }
}

/// Independent stored published and encrypted pending log inventories.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    /// Canonically published mutations and publisher metadata.
    Published,
    /// Proposals sealed to the owner; active readers verify envelopes, only the owner settles.
    Pending,
}

/// One canonical author/device chain, permanently bound to one inventory lane in this protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamRef {
    /// Database the original entry signatures name.
    pub database_id: DatabaseId,
    /// Original signing key.
    pub node_key: NodeKey,
    /// Original device chain; a separate device is used for each lane.
    pub device_id: DeviceId,
    /// Stored-log access and retention boundary; never added to old signed bytes.
    pub lane: Lane,
}

impl StreamRef {
    /// Validate non-placeholder identity fields.
    pub fn check(&self) -> Result<(), ContractError> {
        if [self.database_id, self.node_key, self.device_id].contains(&Hex32::ZERO) {
            return Err(ContractError::Invalid("stream"));
        }
        Ok(())
    }
}

/// Exact contiguous published position. Zero is a genuinely empty chain, not a missing file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    /// Qualified canonical chain and stored-log lane.
    pub stream: StreamRef,
    /// Last committed canonical sequence, or zero at genesis.
    pub seq: U64,
    /// Canonical entry hash at `seq`, or all zero at genesis.
    pub hash: EntryHash,
}

impl Position {
    /// Validate genesis and non-genesis framing.
    pub fn check(&self) -> Result<(), ContractError> {
        self.stream.check()?;
        if (self.seq.get() == 0) != (self.hash == Hex32::ZERO) {
            return Err(ContractError::Invalid("position"));
        }
        Ok(())
    }
}
