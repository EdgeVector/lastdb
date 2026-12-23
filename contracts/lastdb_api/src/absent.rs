//! An optional field the contract may omit but never sends as null.
//!
//! serde reads JSON null into `None` for an `Option<T>` field, while the contract schema for
//! such a field (`schemars(with = "T")`) refuses null. [`present`] closes that gap: with
//! `#[serde(default)]` it runs only when the field is present, and it refuses null, so the node
//! accepts exactly what the schema accepts.

use serde::{Deserialize, Deserializer};

/// Deserialize a present field as `Some(T)`; JSON null is refused like any other wrong type.
pub(crate) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// A node that predates the local sync preference omits `sync_enabled`: sync is on.
pub(crate) fn sync_enabled() -> bool {
    true
}
