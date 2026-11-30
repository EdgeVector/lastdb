//! Alternate keys that LastDB computes from a record's typed fields.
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
//! digit; that is offered for the fixed-width types only.

use crate::alternate_key_recipe::{text_of, AlternateKeyRecipe, RangePart, MAX_VALUE_BYTES};
use crate::field_range_profile::{FieldRangeProfile, RangeStorageProfile};
use crate::{DeclarativeSchemaDefinition, FieldValueType};
use serde_json::Value;
use std::collections::BTreeMap;

/// Ends a text part. It sorts below every character of a text.
pub const TEXT_END: char = '\u{1}';
/// Written before a [`TEXT_END`] or a [`TEXT_ESCAPE`] inside a text part.
pub const TEXT_ESCAPE: char = '\u{2}';

const TEXT: FieldRangeProfile = FieldRangeProfile::TypedV1 {
    scalar: RangeStorageProfile::StringUtf8V1,
};

/// The hash and, when the key has a range, the range of one record under one key.
pub type TypedAddress = (String, Option<String>);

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

const LARGEST_FIRST_TYPES: &str = "newest_first needs an Integer, Date, DateTime or Boolean field";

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

impl AlternateKeyRecipe {
    fn part_type<'a>(
        part: &RangePart,
        schema: &'a DeclarativeSchemaDefinition,
    ) -> Result<&'a FieldValueType, String> {
        match &part.field {
            Some(field) => field_type(schema, field),
            None => schema
                .record_keys
                .as_ref()
                .and_then(|keys| keys.primary.range_type.as_ref())
                .ok_or_else(|| "primary_range needs a schema with a hash_range key".into()),
        }
    }

    /// Check the key against the schema: every field it names is a declared
    /// field with a declared scalar type that has a typed order.
    pub fn check_typed(&self, schema: &DeclarativeSchemaDefinition) -> Result<(), String> {
        let ranged = schema.schema_type == crate::DeclarativeSchemaType::HashRange;
        self.validate(schema.fields.as_deref(), ranged)?;
        if let Some(field) = &self.hash.field {
            profile(field_type(schema, field)?).map_err(|e| format!("field {field}: {e}"))?;
        }
        for part in &self.range {
            let name = part.field.as_deref().unwrap_or("primary_range");
            let ty = Self::part_type(part, schema)?;
            let profile = profile(ty).map_err(|e| format!("field {name}: {e}"))?;
            if part.order.is_some() && profile == TEXT {
                return Err(format!("field {name}: {LARGEST_FIRST_TYPES}"));
            }
        }
        Ok(())
    }

    /// The address of one record under this key, from its fields and its
    /// primary range. `None` when the hash or a part has no value: the field
    /// is absent, null or empty text, or the hash or the whole range is over
    /// [`MAX_VALUE_BYTES`]. Such a record has no entry under the key.
    #[must_use]
    pub fn typed_address(
        &self,
        schema: &DeclarativeSchemaDefinition,
        fields: &BTreeMap<String, Value>,
        primary_range: Option<&str>,
    ) -> Option<TypedAddress> {
        let hash = match (&self.hash.literal, &self.hash.field) {
            (Some(text), _) => text.clone(),
            (None, Some(field)) => {
                let text = fields.get(field).and_then(text_of)?;
                hash_text(field_type(schema, field).ok()?, &text).ok()?
            }
            (None, None) => return None,
        };
        if hash.is_empty() || hash.len() > MAX_VALUE_BYTES {
            return None;
        }
        if self.range.is_empty() {
            return Some((hash, None));
        }
        let mut range = String::new();
        for part in &self.range {
            let text = match &part.field {
                Some(field) => fields.get(field).and_then(text_of)?,
                None => primary_range?.to_owned(),
            };
            let ty = Self::part_type(part, schema).ok()?;
            range.push_str(&encode_part(ty, &text, part.order.is_some()).ok()?);
        }
        (range.len() <= MAX_VALUE_BYTES).then_some((hash, Some(range)))
    }

    /// The hash a read names, in the one text of its type.
    pub fn typed_hash(
        &self,
        schema: &DeclarativeSchemaDefinition,
        hash: &str,
    ) -> Result<String, String> {
        match &self.hash.field {
            Some(field) => hash_text(field_type(schema, field)?, hash),
            None => Ok(hash.to_owned()),
        }
    }

    /// The text of a leading run of whole parts, for an exact range, a prefix
    /// or a bound of a read. `values` holds one typed value for each part.
    pub fn typed_parts(
        &self,
        schema: &DeclarativeSchemaDefinition,
        values: &[Value],
    ) -> Result<String, String> {
        if values.len() > self.range.len() {
            return Err(format!(
                "the key has {} range parts; the read names {}",
                self.range.len(),
                values.len()
            ));
        }
        let mut out = String::new();
        for (part, value) in self.range.iter().zip(values) {
            let name = part.field.as_deref().unwrap_or("primary_range");
            let text = text_of(value).ok_or_else(|| format!("part {name} needs a value"))?;
            let ty = Self::part_type(part, schema)?;
            let encoded = encode_part(ty, &text, part.order.is_some())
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
