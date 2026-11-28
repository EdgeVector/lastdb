//! Row keys and values of the alternate-key sidecar.
//!
//! - `def:{schema}\0{key}`: the key's recipe, state, and counts.
//! - `ak:{schema}\0{key}\0{hash}\0{range}\0{primary hash}\0{primary range}`:
//!   one entry per record per key. Its value is the entry (primary and matched key).
//! - `pk:{schema}\0{key}\0{primary hash}\0{primary range}`: that record's
//!   current value under that key, so a later write deletes its old entry.
//! - `hw`: the change list `id` and the last `seq` the sidecar holds.
//!
//! A schema name, key name, or key value with a NUL gets no entry, so `\0`
//! separates every part. An absent range is the empty text.

use crate::alternate_keys::AlternateEntry;
use crate::schema::types::field::HashRangeFilter;
use crate::schema::types::{KeyValue, SchemaError};
use schema_types::alternate_key_recipe::AlternateKeyRecipe;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

pub(super) const HW_KEY: &str = "hw";
pub(super) const DEF_PREFIX: &str = "def:";

/// Where a key is in its life.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum KeyState {
    /// The old rows are deleted first (`cleared`); then the records are walked
    /// from the record row after `after`.
    Building {
        cleared: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },
    Ready,
    /// No longer read. The follower deletes its rows, then this definition.
    Removing,
}

/// One declared key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct KeyDef {
    pub(crate) recipe: AlternateKeyRecipe,
    pub(crate) state: KeyState,
    /// Records with an entry.
    pub(crate) entries: u64,
    /// Records left out because a part has no value (and no `missing: omit`).
    pub(crate) missing: u64,
}

impl KeyDef {
    pub(super) fn building(recipe: AlternateKeyRecipe) -> Self {
        Self {
            recipe,
            state: KeyState::Building {
                cleared: false,
                after: None,
            },
            entries: 0,
            missing: 0,
        }
    }

    /// The follower keeps a key's entries current while it builds or is ready.
    pub(super) fn followed(&self) -> bool {
        matches!(
            self.state,
            KeyState::Ready | KeyState::Building { cleared: true, .. }
        )
    }
}

/// A record's value under one key: an entry, or counted as missing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Slot {
    Entry(KeyValue),
    Missing,
}

/// The high-water mark: the change list this sidecar follows and its position.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Hw {
    pub(crate) id: String,
    pub(crate) seq: u64,
}

pub(super) fn def_key(schema: &str, name: &str) -> String {
    format!("{DEF_PREFIX}{schema}\0{name}")
}

pub(super) fn parse_def_key(key: &str) -> Option<(String, String)> {
    let (schema, name) = key.strip_prefix(DEF_PREFIX)?.split_once('\0')?;
    Some((schema.to_owned(), name.to_owned()))
}

pub(super) fn ak_prefix(schema: &str, name: &str) -> String {
    format!("ak:{schema}\0{name}\0")
}

pub(super) fn pk_prefix(schema: &str, name: &str) -> String {
    format!("pk:{schema}\0{name}\0")
}

fn key_text(key: &KeyValue) -> String {
    format!(
        "{}\0{}",
        key.hash.as_deref().unwrap_or_default(),
        key.range.as_deref().unwrap_or_default()
    )
}

pub(crate) fn ak_key(schema: &str, name: &str, matched: &KeyValue, primary: &KeyValue) -> String {
    format!(
        "{}{}\0{}",
        ak_prefix(schema, name),
        key_text(matched),
        key_text(primary)
    )
}

pub(super) fn pk_key(schema: &str, name: &str, primary: &KeyValue) -> String {
    format!("{}{}", pk_prefix(schema, name), key_text(primary))
}

/// True when every part of `key` can sit in a sidecar row key.
pub(super) fn indexable(key: &KeyValue) -> bool {
    [&key.hash, &key.range]
        .into_iter()
        .flatten()
        .all(|part| !part.contains('\0'))
}

/// The exclusive end of every key that starts with `prefix`. A UTF-8 key never
/// holds the byte 0xFF.
pub(super) fn prefix_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    end.push(0xff);
    end
}

/// The sidecar rows a `via` filter selects, as `[start, end)`.
pub(crate) fn entry_bounds(
    schema: &str,
    name: &str,
    filter: &HashRangeFilter,
) -> Result<(Vec<u8>, Vec<u8>), SchemaError> {
    let base = ak_prefix(schema, name);
    let whole = |prefix: String| (prefix.as_bytes().to_vec(), prefix_end(&prefix));
    Ok(match filter {
        HashRangeFilter::HashKey(hash) => whole(format!("{base}{hash}\0")),
        HashRangeFilter::HashRangeKey { hash, range } => whole(format!("{base}{hash}\0{range}\0")),
        HashRangeFilter::HashRangePrefix { hash, prefix } => {
            whole(format!("{base}{hash}\0{prefix}"))
        }
        HashRangeFilter::HashRangeRange { hash, start, end } => (
            format!("{base}{hash}\0{start}").into_bytes(),
            format!("{base}{hash}\0{end}").into_bytes(),
        ),
        HashRangeFilter::HashRangeKeys(_) => {
            return Err(SchemaError::InvalidData(
                "alternate reads require an exact key or a range under one hash".into(),
            ))
        }
    })
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, SchemaError> {
    serde_json::to_vec(value)
        .map_err(|e| SchemaError::InvalidData(format!("encode an alternate-key row: {e}")))
}

pub(super) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, SchemaError> {
    serde_json::from_slice(bytes)
        .map_err(|e| SchemaError::InvalidData(format!("an alternate-key row is unreadable: {e}")))
}

pub(super) fn entry_row(primary: &KeyValue, matched: &KeyValue) -> Result<Vec<u8>, SchemaError> {
    encode(&AlternateEntry {
        primary: primary.clone(),
        matched: matched.clone(),
    })
}
