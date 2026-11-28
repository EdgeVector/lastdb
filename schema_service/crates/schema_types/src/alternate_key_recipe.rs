//! Alternate keys declared from record fields, outside the schema.
//!
//! An app declares a schema's alternate keys on each device with one call
//! (`PUT /v1/x/alternate-keys`). LastDB keeps the entries in a local sidecar
//! and computes each record's key value from its fields with the recipe here.
//! The schema, the records and the cloud never see these declarations.

use crate::DeclarativeSchemaDefinition;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Most keys one schema declares.
pub const MAX_KEYS: usize = 16;
/// Most parts in one range.
pub const MAX_RANGE_PARTS: usize = 8;
/// The separator between range parts.
pub const RANGE_SEPARATOR: &str = "#";
/// Longest hash or range value that gets an entry, in bytes.
pub const MAX_VALUE_BYTES: usize = 1024;

/// The hash of a key: a fixed text, or the text of one field.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HashPart {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub literal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

/// The time order of a range part.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartOrder {
    /// The field is a time; the newest value sorts first. See [`newest_first`].
    NewestFirst,
}

/// One part of a range: a field, a field in newest-first time order, or the
/// record's primary range.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangePart {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<PartOrder>,
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub primary_range: bool,
}

/// What a record without a value for a part gets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingRule {
    /// No entry, and the record is not counted.
    Omit,
}

/// One alternate key, declared from fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlternateKeyRecipe {
    pub hash: HashPart,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub range: Vec<RangePart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<MissingRule>,
}

/// The body of `PUT /v1/x/alternate-keys`: one schema and its whole key set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlternateKeySet {
    pub schema: String,
    pub keys: BTreeMap<String, AlternateKeyRecipe>,
}

/// The key value one record gets under one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyOutcome {
    /// An entry with this hash and, when the key has a range, this range.
    Entry { hash: String, range: Option<String> },
    /// A part has no value and the key says `missing: omit`.
    Omitted,
    /// A part has no value. The record is left out and counted.
    Missing,
}

impl AlternateKeySet {
    /// Check the key names and every recipe against the schema.
    pub fn validate(&self, schema: &DeclarativeSchemaDefinition) -> Result<(), String> {
        if self.keys.len() > MAX_KEYS {
            return Err(format!(
                "a schema declares at most {MAX_KEYS} alternate keys"
            ));
        }
        let ranged = schema.schema_type == crate::DeclarativeSchemaType::HashRange;
        for (name, recipe) in &self.keys {
            DeclarativeSchemaDefinition::validate_field_name(name)
                .map_err(|e| format!("alternate key name: {e}"))?;
            if name == "primary" || name.contains('\0') {
                return Err(format!("{name:?} is not a valid alternate key name"));
            }
            recipe
                .validate(schema.fields.as_deref(), ranged)
                .map_err(|e| format!("alternate key {name}: {e}"))?;
        }
        Ok(())
    }
}

impl AlternateKeyRecipe {
    /// Check the recipe. `fields` is the schema's field list when it has one.
    pub fn validate(&self, fields: Option<&[String]>, ranged: bool) -> Result<(), String> {
        let known = |name: &str| -> Result<(), String> {
            if name.is_empty() {
                return Err("a field name is empty".into());
            }
            match fields {
                Some(list) if !list.iter().any(|f| f == name) => {
                    Err(format!("the schema has no field {name}"))
                }
                _ => Ok(()),
            }
        };
        match (&self.hash.literal, &self.hash.field) {
            (Some(text), None) if valid_text(text) => {}
            (Some(_), None) => return Err("hash.literal must be nonempty text".into()),
            (None, Some(field)) => known(field)?,
            _ => return Err("hash takes exactly one of literal or field".into()),
        }
        if self.range.len() > MAX_RANGE_PARTS {
            return Err(format!("a range has at most {MAX_RANGE_PARTS} parts"));
        }
        for part in &self.range {
            match (&part.field, part.primary_range) {
                (Some(field), false) => known(field)?,
                (None, true) if part.order.is_none() && ranged => {}
                (None, true) if part.order.is_none() => {
                    return Err("primary_range needs a schema with a hash_range key".into())
                }
                (None, true) => return Err("primary_range takes no order".into()),
                _ => return Err("a range part takes exactly one of field or primary_range".into()),
            }
        }
        Ok(())
    }

    /// The key value of one record from its fields and its primary range.
    #[must_use]
    pub fn compute(
        &self,
        fields: &BTreeMap<String, Value>,
        primary_range: Option<&str>,
    ) -> KeyOutcome {
        let absent = || match self.missing {
            Some(MissingRule::Omit) => KeyOutcome::Omitted,
            None => KeyOutcome::Missing,
        };
        let hash = match (&self.hash.literal, &self.hash.field) {
            (Some(text), _) => Some(text.clone()),
            (None, Some(field)) => fields.get(field).and_then(text_of),
            (None, None) => None,
        };
        let Some(hash) = hash.filter(|h| h.len() <= MAX_VALUE_BYTES) else {
            return absent();
        };
        if self.range.is_empty() {
            return KeyOutcome::Entry { hash, range: None };
        }
        let mut parts = Vec::with_capacity(self.range.len());
        for part in &self.range {
            let value = match (&part.field, part.order) {
                (Some(field), Some(PartOrder::NewestFirst)) => {
                    fields.get(field).and_then(newest_first)
                }
                (Some(field), None) => fields.get(field).and_then(text_of),
                (None, _) => primary_range.filter(|r| valid_text(r)).map(str::to_owned),
            };
            // A part with the separator in it has no text, so two parts never
            // join into the text of other parts.
            let Some(value) = value.filter(|v| !v.contains(RANGE_SEPARATOR)) else {
                return absent();
            };
            parts.push(value);
        }
        let range = parts.join(RANGE_SEPARATOR);
        if range.len() > MAX_VALUE_BYTES {
            return absent();
        }
        KeyOutcome::Entry {
            hash,
            range: Some(range),
        }
    }
}

fn valid_text(text: &str) -> bool {
    !text.is_empty() && !text.contains('\0')
}

/// The text of a field value: a nonempty string, a number, or a boolean.
/// Null, an empty string, an array, an object, and text with a NUL have none.
#[must_use]
pub fn text_of(value: &Value) -> Option<String> {
    let text = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null | Value::Array(_) | Value::Object(_) => return None,
    };
    valid_text(&text).then_some(text)
}

const NEWEST_SPAN: i128 = 10_i128.pow(22) - 1;
const NEWEST_SHIFT: i128 = 10_i128.pow(21);

/// The one newest-first time encoding of LastDB: 22 decimal digits that sort
/// as text from the newest time to the oldest, to the nanosecond.
///
/// The value is an RFC 3339 date-time string with an offset, or a JSON
/// integer of milliseconds since 1970-01-01T00:00:00Z. The digits are
/// `10^22 - 1 - (nanoseconds since 1970 + 10^21)`, zero-padded to 22 places.
/// Any other value has no newest-first text.
#[must_use]
pub fn newest_first(value: &Value) -> Option<String> {
    let nanos = match value {
        Value::String(text) => crate::datetime_nanos(text).ok()?,
        Value::Number(n) => i128::from(n.as_i64()?).checked_mul(1_000_000)?,
        _ => return None,
    };
    let shifted = nanos.checked_add(NEWEST_SHIFT)?;
    (0..=NEWEST_SPAN)
        .contains(&shifted)
        .then(|| format!("{:022}", NEWEST_SPAN - shifted))
}
