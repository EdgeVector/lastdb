//! An optional stored member is absent or present, never null.
//!
//! serde reads JSON null into `None` for an `Option<T>` member, while the manifest schema of
//! such a member (`schemars(with = "T")`) refuses null. [`present`] closes that gap: with
//! `#[serde(default)]` it runs only when the member is present, and it refuses null, so a
//! reader accepts exactly what the manifest says and what a writer produces.

use serde::{Deserialize, Deserializer};

/// Deserialize a present member as `Some(T)`; JSON null is refused like any other wrong type.
pub(crate) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}
