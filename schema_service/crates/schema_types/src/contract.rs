//! Conversions between the API contract's schema types (`lastdb_api`) and the
//! domain types of this crate.
//!
//! The contract owns the wire shape: a declaration is a
//! [`lastdb_api::DatabasesSchema`] and a stored definition is a
//! [`lastdb_api::SchemaDefinition`]. The domain types carry the behavior:
//! validation, the keys of marked fields, and identity hashing.

use crate::record_keys::{RecordKeyDefinition, RecordKeyKind, RecordKeys};
use crate::{DeclarativeSchemaDefinition, DeclarativeSchemaType, FieldValueType};
use lastdb_api::{
    DatabasesSchema, DeclaredSchemaType, SchemaDefinition, SchemaFieldValueType,
    SchemaRecordKeyDefinition, SchemaRecordKeyKind, SchemaRecordKeys, SchemaType,
};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

/// The message for a contract value this build does not know. A reply may carry one (a newer
/// node sent it); a request or a declaration that carries one is refused.
fn unknown(what: &str) -> String {
    format!("{what} is a value this LastDB does not know")
}

impl TryFrom<SchemaFieldValueType> for FieldValueType {
    type Error = String;

    fn try_from(value: SchemaFieldValueType) -> Result<Self, String> {
        Ok(match value {
            SchemaFieldValueType::String => Self::String,
            SchemaFieldValueType::Integer => Self::Integer,
            SchemaFieldValueType::Float => Self::Float,
            SchemaFieldValueType::Number => Self::Number,
            SchemaFieldValueType::Boolean => Self::Boolean,
            SchemaFieldValueType::Null => Self::Null,
            SchemaFieldValueType::Any => Self::Any,
            SchemaFieldValueType::Date => Self::Date,
            SchemaFieldValueType::DateTime => Self::DateTime,
            SchemaFieldValueType::Array(element) => Self::Array(Box::new((*element).try_into()?)),
            SchemaFieldValueType::Map(value) => Self::Map(Box::new((*value).try_into()?)),
            SchemaFieldValueType::Object(fields) => Self::Object(
                fields
                    .into_iter()
                    .map(|(name, kind)| Ok((name, kind.try_into()?)))
                    .collect::<Result<_, String>>()?,
            ),
            SchemaFieldValueType::OneOf(variants) => Self::OneOf(
                variants
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_, String>>()?,
            ),
            _ => return Err(unknown("a field type")),
        })
    }
}

impl From<&FieldValueType> for SchemaFieldValueType {
    fn from(value: &FieldValueType) -> Self {
        match value {
            FieldValueType::String => Self::String,
            FieldValueType::Integer => Self::Integer,
            FieldValueType::Float => Self::Float,
            FieldValueType::Number => Self::Number,
            FieldValueType::Boolean => Self::Boolean,
            FieldValueType::Null => Self::Null,
            FieldValueType::Any => Self::Any,
            FieldValueType::Date => Self::Date,
            FieldValueType::DateTime => Self::DateTime,
            FieldValueType::Array(element) => Self::Array(Box::new(element.as_ref().into())),
            FieldValueType::Map(value) => Self::Map(Box::new(value.as_ref().into())),
            FieldValueType::Object(fields) => Self::Object(
                fields
                    .iter()
                    .map(|(name, kind)| (name.clone(), kind.into()))
                    .collect(),
            ),
            FieldValueType::OneOf(variants) => {
                Self::OneOf(variants.iter().map(Into::into).collect())
            }
        }
    }
}

impl TryFrom<SchemaType> for DeclarativeSchemaType {
    type Error = String;

    fn try_from(value: SchemaType) -> Result<Self, String> {
        Ok(match value {
            SchemaType::Single => Self::Single,
            SchemaType::Hash => Self::Hash,
            SchemaType::Range => Self::Range,
            SchemaType::HashRange => Self::HashRange,
            _ => return Err(unknown("a schema type")),
        })
    }
}

impl From<&DeclarativeSchemaType> for SchemaType {
    fn from(value: &DeclarativeSchemaType) -> Self {
        match value {
            DeclarativeSchemaType::Single => Self::Single,
            DeclarativeSchemaType::Hash => Self::Hash,
            DeclarativeSchemaType::Range => Self::Range,
            DeclarativeSchemaType::HashRange => Self::HashRange,
        }
    }
}

impl From<DeclaredSchemaType> for DeclarativeSchemaType {
    fn from(value: DeclaredSchemaType) -> Self {
        match value {
            DeclaredSchemaType::Hash => Self::Hash,
            DeclaredSchemaType::HashRange => Self::HashRange,
        }
    }
}

impl TryFrom<SchemaRecordKeyKind> for RecordKeyKind {
    type Error = String;

    fn try_from(value: SchemaRecordKeyKind) -> Result<Self, String> {
        Ok(match value {
            SchemaRecordKeyKind::Hash => Self::Hash,
            SchemaRecordKeyKind::HashRange => Self::HashRange,
            _ => return Err(unknown("a record key kind")),
        })
    }
}

impl From<RecordKeyKind> for SchemaRecordKeyKind {
    fn from(value: RecordKeyKind) -> Self {
        match value {
            RecordKeyKind::Hash => Self::Hash,
            RecordKeyKind::HashRange => Self::HashRange,
        }
    }
}

impl TryFrom<SchemaRecordKeys> for RecordKeys {
    type Error = String;

    fn try_from(value: SchemaRecordKeys) -> Result<Self, String> {
        Ok(Self {
            primary: RecordKeyDefinition {
                kind: value.primary.kind.try_into()?,
                allow_absent: false,
                range_type: value
                    .primary
                    .range_type
                    .map(TryInto::try_into)
                    .transpose()?,
                fields: None,
            },
            marked: BTreeMap::new(),
        })
    }
}

impl From<&RecordKeys> for SchemaRecordKeys {
    /// The primary key only: the keys of marked fields are written as the
    /// field marks, never as alternates.
    fn from(value: &RecordKeys) -> Self {
        Self {
            primary: SchemaRecordKeyDefinition {
                kind: value.primary.kind.into(),
                allow_absent: None,
                range_type: value.primary.range_type.as_ref().map(Into::into),
            },
        }
    }
}

fn to_hash_map<K: Eq + Hash, V>(map: BTreeMap<K, V>) -> HashMap<K, V> {
    map.into_iter().collect()
}

fn to_btree_map<K: Clone + Ord, V: Clone>(map: &HashMap<K, V>) -> BTreeMap<K, V> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

impl DeclarativeSchemaDefinition {
    /// The domain definition of a declared schema. `schema_type`, when the
    /// declaration names one, must match `record_keys.primary.kind`; when it
    /// is absent it comes from that kind. The marks in `field_keys` are
    /// applied and the definition is checked, as for a stored definition.
    ///
    /// # Errors
    ///
    /// A message when the layout does not match the primary key, or when the
    /// definition is not valid.
    pub fn from_declared(declared: DatabasesSchema) -> Result<Self, String> {
        let record_keys = RecordKeys::try_from(declared.record_keys)?;
        let kind_type = record_keys.primary.kind.schema_type();
        let schema_type = match declared.schema_type.map(DeclarativeSchemaType::from) {
            Some(named) if named != kind_type => {
                return Err(format!(
                    "schema_type {named:?} does not match record_keys.primary.kind {:?}",
                    record_keys.primary.kind
                ));
            }
            _ => kind_type,
        };
        Self {
            name: declared.name,
            descriptive_name: declared.descriptive_name,
            purpose_statement: declared.purpose_statement,
            schema_type,
            record_keys: Some(record_keys),
            file_required: declared.file_required,
            fields: (!declared.fields.is_empty()).then_some(declared.fields),
            field_classifications: to_hash_map(declared.field_classifications),
            field_descriptions: to_hash_map(declared.field_descriptions),
            field_interest_categories: to_hash_map(declared.field_interest_categories),
            field_types: declared
                .field_types
                .into_iter()
                .map(|(name, kind)| Ok((name, kind.try_into()?)))
                .collect::<Result<_, String>>()?,
            field_keys: declared.field_keys,
            field_hashes: to_hash_map(declared.field_hashes),
            field_versions: to_hash_map(declared.field_versions),
            field_declarations: to_hash_map(declared.field_declarations),
            identity_hash: None,
            identity_hash_algo_version: None,
            owner_app_id: None,
            extra: disk_format::dto_store::UnknownMembers::new(),
        }
        .finish_decode()
    }

    /// The declaration of this definition: the reverse of [`Self::from_declared`].
    ///
    /// # Errors
    ///
    /// A message when the layout is not one a declaration accepts (Hash or
    /// HashRange), or when the definition has no record keys.
    pub fn to_declared(&self) -> Result<DatabasesSchema, String> {
        let schema_type = match self.schema_type {
            DeclarativeSchemaType::Hash => DeclaredSchemaType::Hash,
            DeclarativeSchemaType::HashRange => DeclaredSchemaType::HashRange,
            ref other => {
                return Err(format!(
                    "schema_type {other:?} cannot be declared; a declaration is Hash or HashRange"
                ))
            }
        };
        let record_keys = self
            .record_keys
            .as_ref()
            .map(SchemaRecordKeys::from)
            .ok_or("the definition has no record_keys")?;
        Ok(DatabasesSchema {
            name: self.name.clone(),
            descriptive_name: self.descriptive_name.clone(),
            purpose_statement: self.purpose_statement.clone(),
            schema_type: Some(schema_type),
            record_keys,
            file_required: self.file_required,
            fields: self.fields.clone().unwrap_or_default(),
            field_classifications: to_btree_map(&self.field_classifications),
            field_descriptions: to_btree_map(&self.field_descriptions),
            field_interest_categories: to_btree_map(&self.field_interest_categories),
            field_types: self
                .field_types
                .iter()
                .map(|(name, kind)| (name.clone(), kind.into()))
                .collect(),
            field_keys: self.field_keys.clone(),
            field_hashes: to_btree_map(&self.field_hashes),
            field_versions: to_btree_map(&self.field_versions),
            field_declarations: to_btree_map(&self.field_declarations),
        })
    }

    /// The stored definition on the wire.
    #[must_use]
    pub fn to_definition(&self) -> SchemaDefinition {
        SchemaDefinition {
            name: self.name.clone(),
            descriptive_name: self.descriptive_name.clone(),
            purpose_statement: self.purpose_statement.clone(),
            schema_type: (&self.schema_type).into(),
            record_keys: self.record_keys.as_ref().map(Into::into),
            file_required: self.file_required,
            fields: self.fields.clone(),
            field_classifications: to_btree_map(&self.field_classifications),
            field_descriptions: to_btree_map(&self.field_descriptions),
            field_interest_categories: to_btree_map(&self.field_interest_categories),
            field_types: self
                .field_types
                .iter()
                .map(|(name, kind)| (name.clone(), kind.into()))
                .collect(),
            field_hashes: to_btree_map(&self.field_hashes),
            field_versions: to_btree_map(&self.field_versions),
            field_declarations: to_btree_map(&self.field_declarations),
            identity_hash: self.identity_hash.clone(),
            identity_hash_algo_version: self.identity_hash_algo_version,
            owner_app_id: self.owner_app_id.clone(),
            field_keys: self.field_keys.clone(),
        }
    }
}
