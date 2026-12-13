//! Reading a signed entry from JSON: the one outcome for a kind this build does not know, and
//! the closed form of an entry.
//!
//! # A kind this build does not know
//!
//! Existing kinds never change and a new kind is an addition, so a node can meet an entry of a
//! kind that only a newer LastDB knows. It cannot hash that entry (the signed bytes of a kind
//! are part of its definition), so it cannot check any later entry of the stream either. The
//! one outcome is [`EntryReadError::NewerLastDb`]: the reader stops at that entry, applies
//! nothing of the stream past it, and reports that the database needs a newer LastDB. It is
//! never read as a damaged entry and never skipped.
//!
//! # The closed form
//!
//! The closed form of an entry is the JSON its own type writes: every field of its kind and
//! no other, an absent optional field left out (never `null`), and the kind's own name as the
//! `namespace` of a kind that has a fixed one. [`read_closed_entry`] accepts only that form.
//! Every author function of this crate writes it.

use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

use crate::entry::SignedEntry;
use crate::kinds::EntryKind;

/// Why JSON was not read as a signed entry.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EntryReadError {
    /// The entry is of a kind this build does not know. The database needs a newer LastDB.
    #[error("this database needs a newer LastDB: it holds a log entry of kind `{kind}`, which this LastDB does not know")]
    NewerLastDb {
        /// The `kind` the entry names, reduced to at most 64 characters of ASCII letters,
        /// digits, `_` and `-`.
        kind: String,
    },
    /// The JSON is not a signed entry of a known kind.
    #[error("not a signed entry")]
    Invalid,
    /// The JSON decodes as an entry and is not its closed form.
    #[error("a signed entry is not in its closed form: {what}")]
    NotClosed {
        /// What differs, for example ``unknown field `extra` ``.
        what: String,
    },
}

/// The `kind` of `value` when it names one this build does not know, reduced for display.
/// `None` when `value` has no string `kind` or names a known kind.
#[must_use]
pub fn unknown_kind(value: &Value) -> Option<String> {
    let kind = value.get("kind")?.as_str()?;
    if EntryKind::from_wire(kind).is_some() {
        return None;
    }
    Some(
        kind.chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
            .take(64)
            .collect(),
    )
}

/// Decode one entry of a known kind and drop every field its kind does not have: the reading
/// of relay protocol 1 ([`crate::v1`]).
pub(crate) fn open_entry(value: Value) -> Result<SignedEntry, EntryReadError> {
    if let Some(kind) = unknown_kind(&value) {
        return Err(EntryReadError::NewerLastDb { kind });
    }
    crate::open_form::decode(value).map_err(|_| EntryReadError::Invalid)
}

/// serde decodes a `SignedEntry` with [`read_closed_entry`]: only the closed form is an entry.
impl<'de> Deserialize<'de> for SignedEntry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        read_closed_entry(&value).map_err(serde::de::Error::custom)
    }
}

/// Read one signed entry from JSON and require its closed form.
///
/// # Errors
///
/// [`EntryReadError::NewerLastDb`] for a kind this build does not know,
/// [`EntryReadError::Invalid`] for anything else that is not an entry, and
/// [`EntryReadError::NotClosed`] when the JSON carries a
/// field its kind does not have, writes an absent field as `null`, writes a value in another
/// form than the entry type does, or names another `namespace` than the fixed one of its kind.
pub fn read_closed_entry(value: &Value) -> Result<SignedEntry, EntryReadError> {
    let entry = open_entry(value.clone())?;
    if let Some(fixed) = entry.kind().fixed_namespace() {
        if value.get("namespace").and_then(Value::as_str) != Some(fixed) {
            return Err(EntryReadError::NotClosed {
                what: format!("the namespace of a `{fixed}` entry is `{fixed}`"),
            });
        }
    }
    let own = serde_json::to_value(&entry).map_err(|_| EntryReadError::Invalid)?;
    if own == *value {
        return Ok(entry);
    }
    Err(EntryReadError::NotClosed {
        what: difference(&own, value, "")
            .unwrap_or_else(|| "it is not the JSON the entry type writes".to_owned()),
    })
}

/// The first place where `given` is not `own`, the JSON the entry type writes.
fn difference(own: &Value, given: &Value, path: &str) -> Option<String> {
    match (own, given) {
        (Value::Object(own), Value::Object(given)) => {
            if let Some(name) = given.keys().find(|name| !own.contains_key(*name)) {
                return Some(format!("unknown field `{path}{name}`"));
            }
            own.iter().find_map(|(name, own)| {
                let inner = format!("{path}{name}.");
                given
                    .get(name)
                    .and_then(|given| difference(own, given, &inner))
            })
        }
        (Value::Array(own), Value::Array(given)) if own.len() == given.len() => own
            .iter()
            .zip(given)
            .enumerate()
            .find_map(|(index, (own, given))| difference(own, given, &format!("{path}{index}."))),
        _ if own == given => None,
        _ => Some(format!(
            "field `{}` is not in the form the entry type writes",
            path.trim_end_matches('.')
        )),
    }
}
