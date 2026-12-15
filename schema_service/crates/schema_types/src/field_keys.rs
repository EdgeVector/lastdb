//! A field marked as an alternate key, or as sorted.
//!
//! The mark is the field's entry in `field_keys`:
//!
//! - `"alternate_key": true` finds records by the field's value.
//! - `"alternate_key": { "order_by": [..] }` does the same and orders the
//!   records under one value by other fields, part by part, left to right.
//! - `"sorted": "ascending" | "largest_first"` lists every record in the
//!   field's order.
//!
//! A read names the field (`via`). LastDB computes each record's entry from
//! the record; an app sends no value. Records that tie on every part come in
//! the order of their primary key. A record with no value for the field or
//! for a part has no entry.
//!
//! The mark is not part of the schema's identity: neither the catalog
//! `identity_hash` nor the definition id reads `field_keys`.
//!
//! The mark types are the API contract's types.

use crate::record_keys::{RecordKeyDefinition, RecordKeyKind, RecordKeys};
use crate::typed_key::{ComputedKey, KeyPart};
use crate::{DeclarativeSchemaDefinition, FieldValueType};
use std::collections::BTreeMap;

pub use lastdb_api::{
    SchemaAlternateKeyMark as AlternateKeyMark, SchemaFieldKey as FieldKey,
    SchemaFieldOrder as FieldOrder, SchemaOrderBy as OrderBy, SchemaOrderPart as OrderPart,
    SchemaOrderedField as OrderedField,
};

/// Most parts in one `order_by`.
pub const MAX_ORDER_PARTS: usize = 8;
/// Most marked fields in one schema.
pub const MAX_KEYS: usize = 16;

/// The key `mark` defines on `field`. `None` for `"alternate_key": false` alone.
fn mark_key(mark: &FieldKey, field: &str) -> Result<Option<ComputedKey>, String> {
    let orders = mark.sorted.into_iter().chain(match &mark.alternate_key {
        Some(AlternateKeyMark::Ordered(by)) => by
            .order_by
            .iter()
            .filter_map(|part| match part {
                OrderPart::Ordered(ordered) => Some(ordered.order),
                OrderPart::Field(_) => None,
            })
            .collect(),
        _ => Vec::new(),
    });
    for order in orders {
        if order == FieldOrder::Unknown {
            return Err(format!("field {field}: an order this LastDB does not know"));
        }
    }
    let part = |part: &OrderPart| match part {
        OrderPart::Field(field) => KeyPart::new(field, FieldOrder::Ascending),
        OrderPart::Ordered(ordered) => KeyPart::new(&ordered.field, ordered.order),
    };
    match (&mark.alternate_key, mark.sorted) {
        (Some(AlternateKeyMark::Flag(false)) | None, None) => Ok(None),
        (Some(AlternateKeyMark::Flag(false)) | None, Some(order)) => Ok(Some(ComputedKey {
            hash: None,
            parts: vec![KeyPart::new(field, order)],
        })),
        (Some(_), Some(_)) => Err("a field is an alternate key or sorted, not both".into()),
        (Some(AlternateKeyMark::Flag(true)), None) => Ok(Some(ComputedKey {
            hash: Some(field.to_owned()),
            parts: Vec::new(),
        })),
        (Some(AlternateKeyMark::Ordered(by)), None) => {
            if by.order_by.len() > MAX_ORDER_PARTS {
                return Err(format!("order_by has at most {MAX_ORDER_PARTS} parts"));
            }
            Ok(Some(ComputedKey {
                hash: Some(field.to_owned()),
                parts: by.order_by.iter().map(part).collect(),
            }))
        }
    }
}

impl DeclarativeSchemaDefinition {
    /// Check every mark in `field_keys` and put the key each one defines in
    /// `record_keys.marked` under the field's name, which is what the
    /// store reads. Entries made here are never written out: `field_keys` is
    /// the declaration.
    pub fn apply_field_keys(&mut self) -> Result<(), String> {
        let mut computed = BTreeMap::new();
        for (field, mark) in &self.field_keys {
            let key = mark_key(mark, field)
                .and_then(|key| key.map(|key| key.check(self).map(|()| key)).transpose())
                .map_err(|e| format!("the mark on field {field}: {e}"))?;
            if let Some(key) = key {
                computed.insert(field.clone(), key);
            }
        }
        let Some(keys) = self.record_keys.as_mut() else {
            return if computed.is_empty() {
                Ok(())
            } else {
                Err("a field marked as an alternate key or sorted needs record_keys".into())
            };
        };
        keys.marked.clear();
        check_names(keys, &computed)?;
        for (field, key) in computed {
            keys.marked.insert(field, definition(key));
        }
        Ok(())
    }
}

impl DeclarativeSchemaDefinition {
    /// Every mark is valid and its key is in `record_keys.marked`.
    pub fn check_field_keys(&self) -> Result<(), String> {
        let mut applied = self.clone();
        applied.apply_field_keys()?;
        (applied.record_keys == self.record_keys)
            .then_some(())
            .ok_or_else(|| "the keys of the marked fields are not applied to this schema".into())
    }
}

fn check_names(keys: &RecordKeys, computed: &BTreeMap<String, ComputedKey>) -> Result<(), String> {
    if keys.marked.len() + computed.len() > MAX_KEYS {
        return Err(format!("a schema has at most {MAX_KEYS} alternate keys"));
    }
    Ok(())
}

/// The stored shape of a computed key: a hash and one text range that holds
/// the typed parts (see `typed_key`).
fn definition(key: ComputedKey) -> RecordKeyDefinition {
    RecordKeyDefinition {
        kind: RecordKeyKind::HashRange,
        allow_absent: true,
        range_type: Some(FieldValueType::String),
        fields: Some(key),
    }
}
