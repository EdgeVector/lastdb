//! Alternate keys that LastDB computes from a record's typed fields (see
//! `field_keys` for how a schema marks a field).
//!
//! The range of such a key is its parts in order, joined with no separator.
//! Each part is in the order-preserving form the primary typed range keys use
//! (`field_range_profile`), so there is one definition of typed order:
//!
//! - an Integer is 16 hex digits, a Date 6, a DateTime 18, a Boolean one
//!   digit. These have a fixed width, so the next part starts at a known place.
//! - a String is its text followed by [`TEXT_END`]. Inside the text,
//!   [`TEXT_END`] and [`TEXT_ESCAPE`] are written with [`TEXT_ESCAPE`] before
//!   them. No text holds a NUL. The end mark sorts below every character a
//!   text can continue with, so `"a"` sorts before `"ab"`, and no value of one
//!   part can read as the start of the next part.
//!
//! Ranges therefore compare part by part, left to right, as plain text. A
//! leading run of whole parts is a text prefix of every range that starts with
//! those values. A part ordered largest first writes the complement of each
//! digit; that is offered for the fixed-width types only. After the parts
//! every range holds the record's primary key (its hash as a text part, then
//! its typed range when it has one). The limit of [`MAX_VALUE_BYTES`] is on
//! the hash and on the parts; the primary key is not counted, and the stored
//! key stays far inside the 64 KiB key bound of the store.

use crate::field_keys::FieldOrder;
use crate::field_range_profile::{FieldRangeProfile, RangeStorageProfile};
use crate::{DeclarativeSchemaDefinition, FieldValueType};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

/// Longest hash or range value that gets an entry, in bytes.
pub const MAX_VALUE_BYTES: usize = 1024;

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
    (!text.is_empty() && !text.contains('\0')).then_some(text)
}

/// Ends a text part. It sorts below every character of a text.
pub const TEXT_END: char = disk_format::kv::TYPED_KEY_TEXT_END;
/// Written before a [`TEXT_END`] or a [`TEXT_ESCAPE`] inside a text part.
pub const TEXT_ESCAPE: char = disk_format::kv::TYPED_KEY_TEXT_ESCAPE;

const TEXT: FieldRangeProfile = FieldRangeProfile::TypedV1 {
    scalar: RangeStorageProfile::StringUtf8V1,
};

/// The hash of every entry of a sorted field: one list of all records.
pub const ALL_RECORDS: &str = "all";

/// The hash and the range of one record under one key.
pub type TypedAddress = (String, String);

/// One part of a key's range: a field and its order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KeyPart {
    pub field: String,
    pub largest_first: bool,
}

impl KeyPart {
    #[must_use]
    pub fn new(field: &str, order: FieldOrder) -> Self {
        Self {
            field: field.to_owned(),
            largest_first: order == FieldOrder::LargestFirst,
        }
    }
}

/// A key LastDB computes from a record: the field whose value is the hash
/// (`None` for a sorted field, which lists all records) and the parts of the
/// range. The record's primary key follows the parts in every range, so
/// records that tie on every part come in the order of their primary key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ComputedKey {
    pub hash: Option<String>,
    pub parts: Vec<KeyPart>,
}

const KEY_TYPES: &str = "a key or an order part is an Integer, Date, DateTime, Boolean or String field; a Float or Number field cannot be one";

fn profile(field_type: &FieldValueType) -> Result<FieldRangeProfile, String> {
    FieldRangeProfile::for_field_type(Some(field_type))
}

/// One part of a range, from the text of its value.
pub fn encode_part(
    field_type: &FieldValueType,
    text: &str,
    largest_first: bool,
) -> Result<String, String> {
    let profile = profile(field_type)?;
    let stored = profile.encode_value(text)?;
    match (profile == TEXT, largest_first) {
        (true, false) => Ok(end_text(&stored)),
        (true, true) => Err(LARGEST_FIRST_TYPES.into()),
        (false, false) => Ok(stored),
        (false, true) => Ok(complement(&stored)),
    }
}

const LARGEST_FIRST_TYPES: &str = "largest_first needs an Integer, Date, DateTime or Boolean field";

fn end_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 1);
    for c in text.chars() {
        if matches!(c, TEXT_END | TEXT_ESCAPE) {
            out.push(TEXT_ESCAPE);
        }
        out.push(c);
    }
    out.push(TEXT_END);
    out
}

/// Each hex digit `d` becomes `15 - d`, so larger values sort first.
fn complement(digits: &str) -> String {
    digits
        .chars()
        .map(|c| {
            let value = c.to_digit(16).unwrap_or(0);
            char::from_digit(15 - value, 16).unwrap_or('0')
        })
        .collect()
}

/// The one text of a hash value of this type: `7` for `007`, one UTC form for
/// every spelling of an instant. Two equal values always give the same hash.
pub fn hash_text(field_type: &FieldValueType, text: &str) -> Result<String, String> {
    let profile = profile(field_type)?;
    profile.decode_value(&profile.encode_value(text)?)
}

impl ComputedKey {
    /// Check the key against the schema: every field it names is a declared
    /// field with a declared type that has a typed order.
    pub fn check(&self, schema: &DeclarativeSchemaDefinition) -> Result<(), String> {
        let typed = |field: &str| -> Result<FieldRangeProfile, String> {
            let listed = schema.fields.as_deref();
            if listed.is_some_and(|list| !list.iter().any(|f| f == field)) {
                return Err(format!("the schema has no field {field}"));
            }
            profile(field_type(schema, field)?).map_err(|_| format!("field {field}: {KEY_TYPES}"))
        };
        if let Some(field) = &self.hash {
            typed(field)?;
        }
        for part in &self.parts {
            if typed(&part.field)? == TEXT && part.largest_first {
                return Err(format!("field {}: {LARGEST_FIRST_TYPES}", part.field));
            }
        }
        Ok(())
    }

    /// The address of one record under this key, from its fields and its
    /// primary key. `None` when the hash field or a part has no value: the
    /// field is absent, null or empty text, or the hash or the parts are over
    /// [`MAX_VALUE_BYTES`]. Such a record has no entry under the key.
    #[must_use]
    pub fn address(
        &self,
        schema: &DeclarativeSchemaDefinition,
        fields: &BTreeMap<String, Value>,
        primary: (&str, Option<&str>),
    ) -> Option<TypedAddress> {
        let hash = match &self.hash {
            Some(field) => {
                let text = fields.get(field).and_then(text_of)?;
                hash_text(field_type(schema, field).ok()?, &text).ok()?
            }
            None => ALL_RECORDS.to_owned(),
        };
        let mut range = String::new();
        for part in &self.parts {
            let text = fields.get(&part.field).and_then(text_of)?;
            let ty = field_type(schema, &part.field).ok()?;
            range.push_str(&encode_part(ty, &text, part.largest_first).ok()?);
        }
        if hash.is_empty() || hash.len() > MAX_VALUE_BYTES || range.len() > MAX_VALUE_BYTES {
            return None;
        }
        // The primary key ends every range: ties have one order on every device.
        range.push_str(&end_text(primary.0));
        let keys = schema.record_keys.as_ref()?;
        if let Some(ty) = &keys.primary.range_type {
            range.push_str(&encode_part(ty, primary.1?, false).ok()?);
        }
        Some((hash, range))
    }

    /// The hash a read names, in the one text of its type. A sorted field takes none.
    pub fn read_hash(
        &self,
        schema: &DeclarativeSchemaDefinition,
        hash: Option<&Value>,
    ) -> Result<String, String> {
        match (&self.hash, hash) {
            (None, None) => Ok(ALL_RECORDS.to_owned()),
            (None, Some(_)) => Err("a read through a sorted field names no hash".into()),
            (Some(field), None) => Err(format!("the read names a value of {field} as its hash")),
            (Some(field), Some(value)) => {
                let text = text_of(value).ok_or("the hash is text, a number or a boolean")?;
                hash_text(field_type(schema, field)?, &text).map_err(|e| format!("hash: {e}"))
            }
        }
    }

    /// The text of a leading run of whole parts, for a prefix or a bound of a
    /// read. `values` holds one typed value for each part, in order.
    pub fn read_parts(
        &self,
        schema: &DeclarativeSchemaDefinition,
        values: &[Value],
    ) -> Result<String, String> {
        if values.len() > self.parts.len() {
            return Err(format!(
                "the key has {} ordered parts; the read names {}",
                self.parts.len(),
                values.len()
            ));
        }
        let mut out = String::new();
        for (part, value) in self.parts.iter().zip(values) {
            let name = &part.field;
            let text = text_of(value).ok_or_else(|| format!("part {name} needs a value"))?;
            let ty = field_type(schema, name)?;
            let encoded = encode_part(ty, &text, part.largest_first)
                .map_err(|e| format!("part {name}: {e}"))?;
            out.push_str(&encoded);
        }
        Ok(out)
    }
}

fn field_type<'a>(
    schema: &'a DeclarativeSchemaDefinition,
    field: &str,
) -> Result<&'a FieldValueType, String> {
    schema
        .field_types
        .get(field)
        .ok_or_else(|| format!("field {field} has no declared type"))
}
