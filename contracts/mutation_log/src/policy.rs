//! Immutable publication policy, authenticated by a database's birth.

use serde::{Deserialize, Serialize};

/// Who publishes a database's records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DatabasePolicy {
    /// The publisher's streams supply all records. Members may propose updates.
    #[default]
    Publisher,
    /// The publisher and members with write grants publish their own records.
    MultiWriter,
}

impl DatabasePolicy {
    /// The historical publication policy. Its birth keeps the legacy encoding.
    #[must_use]
    pub fn is_publisher(&self) -> bool {
        *self == Self::Publisher
    }

    /// Domain suffix for the database-key proof and the signed birth entry.
    pub(crate) const fn proof_suffix(self) -> &'static [u8] {
        match self {
            Self::Publisher => b"",
            Self::MultiWriter => b"\0lastdb:birth-policy:multi-writer:v1",
        }
    }
}
