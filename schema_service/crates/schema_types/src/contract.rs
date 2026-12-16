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
    DatabasesSchema, DeclaredField, SchemaDefinition, SchemaFieldValueType,
    SchemaRecordKeyDefinition, SchemaRecordKeyKind, SchemaRecordKeys, SchemaType,
};
use std::collections::{BTreeMap, HashMap};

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
            SchemaType::Hash => Self::Hash,
            SchemaType::HashRange => Self::HashRange,
            _ => return Err(unknown("a schema type")),
        })
    }
}

impl From<&DeclarativeSchemaType> for SchemaType {
    fn from(value: &DeclarativeSchemaType) -> Self {
        match value {
            DeclarativeSchemaType::Hash => Self::Hash,
            DeclarativeSchemaType::HashRange => Self::HashRange,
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
                range_type: value.primary.range_type.as_ref().map(Into::into),
            },
        }
    }
}

fn to_btree_map<K: Clone + Ord, V: Clone>(map: &HashMap<K, V>) -> BTreeMap<K, V> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

impl DeclarativeSchemaDefinition {
    /// The domain definition of a declared schema. The layout comes from
    /// `record_keys.primary.kind`. Each declared field fills the stored side maps
    /// (type, key mark, description, classifications, interest category, version);
    /// the marks are applied and the definition is checked, as for a stored definition.
    ///
    /// # Errors
    ///
    /// A message when a field type or key kind is unknown, or when the definition
    /// is not valid.
    pub fn from_declared(declared: DatabasesSchema) -> Result<Self, String> {
        let record_keys = RecordKeys::try_from(declared.record_keys)?;
        let schema_type = record_keys.primary.kind.schema_type();
        let mut definition = Self {
            name: declared.name,
            descriptive_name: declared.descriptive_name,
            purpose_statement: declared.purpose_statement,
            schema_type,
            record_keys: Some(record_keys),
            file_required: declared.file_required,
            fields: (!declared.fields.is_empty())
                .then(|| declared.fields.keys().cloned().collect()),
            field_classifications: HashMap::new(),
            field_descriptions: HashMap::new(),
            field_interest_categories: HashMap::new(),
            field_types: HashMap::new(),
            field_keys: BTreeMap::new(),
            field_hashes: HashMap::new(),
            field_versions: HashMap::new(),
            field_declarations: HashMap::new(),
            identity_hash: None,
            identity_hash_algo_version: None,
            owner_app_id: None,
            extra: disk_format::dto_store::UnknownMembers::new(),
        };
        for (name, field) in declared.fields {
            definition
                .field_types
                .insert(name.clone(), field.field_type.try_into()?);
            if let Some(key) = field.key {
                definition.field_keys.insert(name.clone(), key);
            }
            if let Some(description) = field.description {
                definition
                    .field_descriptions
                    .insert(name.clone(), description);
            }
            if !field.classifications.is_empty() {
                definition
                    .field_classifications
                    .insert(name.clone(), field.classifications);
            }
            if let Some(category) = field.interest_category {
                definition
                    .field_interest_categories
                    .insert(name.clone(), category);
            }
            if let Some(version) = field.version {
                definition.field_versions.insert(name, version);
            }
        }
        definition.finish_decode()
    }

    /// The declaration of this definition: the reverse of [`Self::from_declared`]. A field
    /// named only in a side map (a description without a type) has no declared form and is
    /// left out, as the node would refuse it.
    ///
    /// # Errors
    ///
    /// A message when the definition has no record keys.
    pub fn to_declared(&self) -> Result<DatabasesSchema, String> {
        let record_keys = self
            .record_keys
            .as_ref()
            .map(SchemaRecordKeys::from)
            .ok_or("the definition has no record_keys")?;
        let fields = self
            .field_types
            .iter()
            .map(|(name, kind)| {
                let field = DeclaredField {
                    field_type: kind.into(),
                    key: self.field_keys.get(name).cloned(),
                    description: self.field_descriptions.get(name).cloned(),
                    classifications: self
                        .field_classifications
                        .get(name)
                        .cloned()
                        .unwrap_or_default(),
                    interest_category: self.field_interest_categories.get(name).cloned(),
                    version: self.field_versions.get(name).copied(),
                };
                (name.clone(), field)
            })
            .collect();
        Ok(DatabasesSchema {
            name: self.name.clone(),
            descriptive_name: self.descriptive_name.clone(),
            purpose_statement: self.purpose_statement.clone(),
            record_keys,
            file_required: self.file_required,
            fields,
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
