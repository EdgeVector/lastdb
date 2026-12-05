//! Unsigned millisecond counts as canonical decimal strings.

use serde::{Deserialize, Serialize};

use crate::ContractError;

/// Milliseconds since the Unix epoch, encoded as a canonical decimal string.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Millis(u64);

impl Millis {
    /// Read the integer.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Wrap a millisecond count. Zero is representable; callers reject it where time must move.
    #[must_use]
    pub const fn from_u64(value: u64) -> Self {
        Self(value)
    }
}

impl Serialize for Millis {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for Millis {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        parse_millis(&value).map_err(serde::de::Error::custom)
    }
}

pub(crate) fn parse_millis(value: &str) -> Result<Millis, ContractError> {
    if value.is_empty()
        || (value.len() > 1 && value.starts_with('0'))
        || !value.as_bytes().iter().all(u8::is_ascii_digit)
    {
        return Err(ContractError::Invalid("millis"));
    }
    value
        .parse()
        .map(Millis)
        .map_err(|_| ContractError::Invalid("millis"))
}
