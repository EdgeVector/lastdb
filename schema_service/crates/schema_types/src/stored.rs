//! A schema definition to and from its stored row (`disk_format::dto_schema::SchemaRow`).
//!
//! The node stores a schema as the row type of the home contract, not as the definition type
//! the API and the signed log carry. The two change under different rules, so the conversion
//! is written out member by member.

use crate::field_keys::{AlternateKeyMark, FieldKey, FieldOrder, OrderBy, OrderPart, OrderedField};
use crate::record_keys::{RecordKeyDefinition, RecordKeyKind, RecordKeys};
use crate::{DeclarativeSchemaDefinition, DeclarativeSchemaType, FieldValueType};
use disk_format::dto_schema::{
    FieldTypeRow, RecordKeyKindRow, RecordKeyRow, RecordKeysRow, SchemaRow, SchemaTypeRow,
};
use disk_format::dto_store_replay::{
    AlternateKeyMarkRow, FieldKeyRow, FieldOrderRow, OrderByRow, OrderPartRow, OrderedFieldRow,
};
use std::collections::BTreeMap;

const fn order_to_row(order: FieldOrder) -> FieldOrderRow {
    match order {
        FieldOrder::LargestFirst => FieldOrderRow::LargestFirst,
        // A declaration with an unknown order is refused before it is stored (`mark_key`).
        FieldOrder::Ascending | FieldOrder::Unknown => FieldOrderRow::Ascending,
    }
}

const fn order_from_row(order: FieldOrderRow) -> FieldOrder {
    match order {
        FieldOrderRow::Ascending => FieldOrder::Ascending,
        FieldOrderRow::LargestFirst => FieldOrder::LargestFirst,
    }
}

fn order_part_to_row(part: &OrderPart) -> OrderPartRow {
    match part {
        OrderPart::Field(name) => OrderPartRow::Field(name.clone()),
        OrderPart::Ordered(ordered) => OrderPartRow::Ordered(OrderedFieldRow {
            field: ordered.field.clone(),
            order: order_to_row(ordered.order),
        }),
    }
}

fn order_part_from_row(part: OrderPartRow) -> OrderPart {
    match part {
        OrderPartRow::Field(name) => OrderPart::Field(name),
        OrderPartRow::Ordered(ordered) => OrderPart::Ordered(OrderedField {
            field: ordered.field,
            order: order_from_row(ordered.order),
        }),
    }
}

/// The stored form of a field mark.
#[must_use]
pub fn field_key_to_row(key: &FieldKey) -> FieldKeyRow {
    FieldKeyRow {
        alternate_key: key.alternate_key.as_ref().map(|mark| match mark {
            AlternateKeyMark::Flag(flag) => AlternateKeyMarkRow::Flag(*flag),
            AlternateKeyMark::Ordered(by) => AlternateKeyMarkRow::Ordered(OrderByRow {
                order_by: by.order_by.iter().map(order_part_to_row).collect(),
            }),
        }),
        sorted: key.sorted.map(order_to_row),
    }
}

/// A field mark from its stored form.
#[must_use]
pub fn field_key_from_row(row: FieldKeyRow) -> FieldKey {
    FieldKey {
        alternate_key: row.alternate_key.map(|mark| match mark {
            AlternateKeyMarkRow::Flag(flag) => AlternateKeyMark::Flag(flag),
            AlternateKeyMarkRow::Ordered(by) => AlternateKeyMark::Ordered(OrderBy {
                order_by: by.order_by.into_iter().map(order_part_from_row).collect(),
            }),
        }),
        sorted: row.sorted.map(order_from_row),
    }
}

fn type_to_row(ty: &FieldValueType) -> FieldTypeRow {
    match ty {
        FieldValueType::String => FieldTypeRow::String,
        FieldValueType::Integer => FieldTypeRow::Integer,
        FieldValueType::Float => FieldTypeRow::Float,
        FieldValueType::Number => FieldTypeRow::Number,
        FieldValueType::Boolean => FieldTypeRow::Boolean,
        FieldValueType::Null => FieldTypeRow::Null,
        FieldValueType::Array(of) => FieldTypeRow::Array(Box::new(type_to_row(of))),
        FieldValueType::Map(of) => FieldTypeRow::Map(Box::new(type_to_row(of))),
        FieldValueType::Object(members) => FieldTypeRow::Object(
            members
                .iter()
                .map(|(name, ty)| (name.clone(), type_to_row(ty)))
                .collect(),
        ),
        FieldValueType::OneOf(of) => FieldTypeRow::OneOf(of.iter().map(type_to_row).collect()),
        FieldValueType::Any => FieldTypeRow::Any,
        FieldValueType::Date => FieldTypeRow::Date,
        FieldValueType::DateTime => FieldTypeRow::DateTime,
    }
}

fn type_from_row(row: FieldTypeRow) -> FieldValueType {
    match row {
        FieldTypeRow::String => FieldValueType::String,
        FieldTypeRow::Integer => FieldValueType::Integer,
        FieldTypeRow::Float => FieldValueType::Float,
        FieldTypeRow::Number => FieldValueType::Number,
        FieldTypeRow::Boolean => FieldValueType::Boolean,
        FieldTypeRow::Null => FieldValueType::Null,
        FieldTypeRow::Array(of) => FieldValueType::Array(Box::new(type_from_row(*of))),
        FieldTypeRow::Map(of) => FieldValueType::Map(Box::new(type_from_row(*of))),
        FieldTypeRow::Object(members) => FieldValueType::Object(
            members
                .into_iter()
                .map(|(name, ty)| (name, type_from_row(ty)))
                .collect(),
        ),
        FieldTypeRow::OneOf(of) => {
            FieldValueType::OneOf(of.into_iter().map(type_from_row).collect())
        }
        FieldTypeRow::Any => FieldValueType::Any,
        FieldTypeRow::Date => FieldValueType::Date,
        FieldTypeRow::DateTime => FieldValueType::DateTime,
    }
}

fn keys_to_row(keys: &RecordKeys) -> RecordKeysRow {
    RecordKeysRow {
        primary: RecordKeyRow {
            kind: match keys.primary.kind {
                RecordKeyKind::Hash => RecordKeyKindRow::Hash,
                RecordKeyKind::HashRange => RecordKeyKindRow::HashRange,
            },
            allow_absent: keys.primary.allow_absent,
            range_type: keys.primary.range_type.as_ref().map(type_to_row),
        },
    }
}

fn keys_from_row(row: RecordKeysRow) -> RecordKeys {
    RecordKeys {
        primary: RecordKeyDefinition {
            kind: match row.primary.kind {
                RecordKeyKindRow::Hash => RecordKeyKind::Hash,
                RecordKeyKindRow::HashRange => RecordKeyKind::HashRange,
            },
            allow_absent: row.primary.allow_absent,
            range_type: row.primary.range_type.map(type_from_row),
            fields: None,
        },
        marked: BTreeMap::new(),
    }
}

fn sorted<V: Clone>(map: &std::collections::HashMap<String, V>) -> BTreeMap<String, V> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

impl DeclarativeSchemaDefinition {
    /// The row a node stores for this definition.
    #[must_use]
    pub fn to_row(&self) -> SchemaRow {
        SchemaRow {
            name: self.name.clone(),
            descriptive_name: self.descriptive_name.clone(),
            purpose_statement: self.purpose_statement.clone(),
            schema_type: match self.schema_type {
                DeclarativeSchemaType::Single => SchemaTypeRow::Single,
                DeclarativeSchemaType::Hash => SchemaTypeRow::Hash,
                DeclarativeSchemaType::Range => SchemaTypeRow::Range,
                DeclarativeSchemaType::HashRange => SchemaTypeRow::HashRange,
            },
            record_keys: self.record_keys.as_ref().map(keys_to_row),
            file_required: self.file_required,
            fields: self.fields.clone(),
            field_classifications: sorted(&self.field_classifications),
            field_descriptions: sorted(&self.field_descriptions),
            field_interest_categories: sorted(&self.field_interest_categories),
            field_types: self
                .field_types
                .iter()
                .map(|(name, ty)| (name.clone(), type_to_row(ty)))
                .collect(),
            field_keys: self
                .field_keys
                .iter()
                .map(|(name, key)| (name.clone(), field_key_to_row(key)))
                .collect(),
            field_hashes: sorted(&self.field_hashes),
            field_versions: sorted(&self.field_versions),
            field_declarations: sorted(&self.field_declarations),
            identity_hash: self.identity_hash.clone(),
            identity_hash_algo_version: self.identity_hash_algo_version,
            owner_app_id: self.owner_app_id.clone(),
            extra: self.extra.clone(),
        }
    }

    /// The definition a stored row holds, member for member. The keys of the marked fields
    /// are not in place yet and nothing is checked: the caller applies and validates, as it
    /// does for a definition it reads from JSON.
    #[must_use]
    pub fn from_row(row: SchemaRow) -> Self {
        Self {
            name: row.name,
            descriptive_name: row.descriptive_name,
            purpose_statement: row.purpose_statement,
            schema_type: match row.schema_type {
                SchemaTypeRow::Single => DeclarativeSchemaType::Single,
                SchemaTypeRow::Hash => DeclarativeSchemaType::Hash,
                SchemaTypeRow::Range => DeclarativeSchemaType::Range,
                SchemaTypeRow::HashRange => DeclarativeSchemaType::HashRange,
            },
            record_keys: row.record_keys.map(keys_from_row),
            file_required: row.file_required,
            fields: row.fields,
            field_classifications: row.field_classifications.into_iter().collect(),
            field_descriptions: row.field_descriptions.into_iter().collect(),
            field_interest_categories: row.field_interest_categories.into_iter().collect(),
            field_types: row
                .field_types
                .into_iter()
                .map(|(name, ty)| (name, type_from_row(ty)))
                .collect(),
            field_keys: row
                .field_keys
                .into_iter()
                .map(|(name, key)| (name, field_key_from_row(key)))
                .collect(),
            field_hashes: row.field_hashes.into_iter().collect(),
            field_versions: row.field_versions.into_iter().collect(),
            field_declarations: row.field_declarations.into_iter().collect(),
            identity_hash: row.identity_hash,
            identity_hash_algo_version: row.identity_hash_algo_version,
            owner_app_id: row.owner_app_id,
            extra: row.extra,
        }
    }
}
