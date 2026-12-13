//! Signed entries as relay protocol 1 reads them. Frozen: protocol 1 is retired once no released
//! LastDB speaks it, and this module is deleted with it. Nothing outside protocol 1 uses it.
//!
//! Protocol 1 reads an entry openly: a field its kind does not have is dropped, and the
//! `namespace` of a kind that has a fixed one is not checked. The bytes a signature covers, the
//! entry hash and the JSON an entry is written as are the same in both protocols, so an entry
//! stored under protocol 1 in its closed form is an entry of protocol 2 unchanged.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::read::{open_entry, EntryReadError};

/// A signed entry read as protocol 1 reads it. It is written exactly as [`crate::SignedEntry`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct SignedEntry(pub crate::SignedEntry);

/// The schema of an entry is the same in both protocols as the types give it. Protocol 2 closes
/// it where it builds its document.
#[cfg(feature = "schema")]
impl schemars::JsonSchema for SignedEntry {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        <crate::SignedEntry as schemars::JsonSchema>::schema_name()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        <crate::SignedEntry as schemars::JsonSchema>::schema_id()
    }

    fn inline_schema() -> bool {
        <crate::SignedEntry as schemars::JsonSchema>::inline_schema()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <crate::SignedEntry as schemars::JsonSchema>::json_schema(generator)
    }
}

impl<'de> Deserialize<'de> for SignedEntry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        read_entry(value)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

/// Read the JSON bytes of one signed entry as protocol 1 does. A node that speaks protocol 1
/// reads the entries it stored with this, so it reads what it stored as it always did.
///
/// # Errors
///
/// The error of the JSON reader, or of [`read_entry`].
pub fn from_slice(bytes: &[u8]) -> Result<crate::SignedEntry, serde_json::Error> {
    serde_json::from_slice::<SignedEntry>(bytes).map(|entry| entry.0)
}

/// Read one signed entry from JSON as protocol 1 does.
///
/// # Errors
///
/// [`EntryReadError::NewerLastDb`] for a kind this build does not know, and
/// [`EntryReadError::Invalid`] for anything else that is not an entry.
pub fn read_entry(value: Value) -> Result<crate::SignedEntry, EntryReadError> {
    open_entry(value)
}
