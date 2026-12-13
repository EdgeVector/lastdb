//! Per-field replay stamp provenance for additive schema superset merges.
//!
//! Each schema has one metadata row at
//! `signed-replay-winner:schema-fields:<sha256(schema)>` recording the highest
//! `ReplayStamp` that explicitly declared each field (and `purpose_statement`).
//! Preserving field-level provenance makes concurrent 3+-device schema merges
//! order-independent: merging an older field into a newer schema never promotes
//! that field's mark provenance to the newer schema's stamp.

use super::{read_err, Metadata, ReplayStamp, Res};
use crate::schema::types::{FieldValueType, Schema, SchemaError};
use disk_format::dto_store_replay::SchemaReplayFieldWinnersRow;
use disk_format::kv as dk;
use lastdb_model::hex::sha256_hex;
use schema_types::field_keys::FieldKey;
use schema_types::stored::{field_key_from_row, field_key_to_row};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Originating winning `ReplayStamp` for each optional per-field metadata map
/// (`field_versions`, `field_declarations`, `field_classifications`,
/// `field_interest_categories`) plus inherited `field_types` narrowings and
/// `field_descriptions` so inherited field attributes merge and reconcile at
/// schema fences independently of replay order.
pub use disk_format::dto_store_replay::FieldMetaStampsRow as FieldMetaStamps;

/// Originating winning `ReplayStamp` for each field (and `purpose_statement`)
/// of an installed schema, optional per-field metadata provenance, plus active
/// marks temporarily deferred when more than `MAX_KEYS` higher-stamped marks
/// are concurrently present.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaReplayFieldWinners {
    #[serde(default)]
    pub fields: BTreeMap<String, ReplayStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<ReplayStamp>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deferred_keys: BTreeMap<String, FieldKey>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub meta: BTreeMap<String, FieldMetaStamps>,
}

impl SchemaReplayFieldWinners {
    /// Build provenance for a schema where every declared field, optional
    /// metadata entry, and non-empty `purpose_statement` originates at `stamp`.
    #[must_use]
    pub fn from_schema(schema: &Schema, stamp: &ReplayStamp) -> Self {
        let mut fields = BTreeMap::new();
        let mut meta = BTreeMap::new();
        for field in schema
            .fields
            .iter()
            .flatten()
            .chain(schema.field_types.keys())
        {
            if fields.contains_key(field) {
                continue;
            }
            fields.insert(field.clone(), stamp.clone());
            let entry = FieldMetaStamps {
                version: schema
                    .field_versions
                    .contains_key(field)
                    .then(|| stamp.clone()),
                declaration: schema
                    .field_declarations
                    .contains_key(field)
                    .then(|| stamp.clone()),
                classification: schema
                    .field_classifications
                    .contains_key(field)
                    .then(|| stamp.clone()),
                interest_category: schema
                    .field_interest_categories
                    .contains_key(field)
                    .then(|| stamp.clone()),
                field_type: (*schema.get_field_type(field) != FieldValueType::Any)
                    .then(|| stamp.clone()),
                description: schema
                    .field_descriptions
                    .get(field)
                    .is_some_and(|text| !text.is_empty())
                    .then(|| stamp.clone()),
            };
            if !entry.is_empty() {
                meta.insert(field.clone(), entry);
            }
        }
        let purpose = schema
            .purpose_statement
            .as_deref()
            .filter(|text| !text.is_empty())
            .map(|_| stamp.clone());
        Self {
            fields,
            purpose,
            deferred_keys: BTreeMap::new(),
            meta,
        }
    }

    /// Refuse a stored provenance row that does not exactly cover `schema`.
    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), SchemaError> {
        let mut fields = std::collections::BTreeSet::new();
        fields.extend(schema.fields.iter().flatten().cloned());
        fields.extend(schema.field_types.keys().cloned());
        if self
            .fields
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            != fields
        {
            return Err(provenance_error());
        }
        let has_purpose = schema
            .purpose_statement
            .as_deref()
            .is_some_and(|text| !text.is_empty());
        if self.purpose.is_some() != has_purpose
            || self
                .deferred_keys
                .keys()
                .any(|field| !fields.contains(field))
            || self.meta.keys().any(|field| !fields.contains(field))
        {
            return Err(provenance_error());
        }
        for field in fields {
            let expected = [
                schema.field_versions.contains_key(&field),
                schema.field_declarations.contains_key(&field),
                schema.field_classifications.contains_key(&field),
                schema.field_interest_categories.contains_key(&field),
                *schema.get_field_type(&field) != FieldValueType::Any,
                schema
                    .field_descriptions
                    .get(&field)
                    .is_some_and(|text| !text.is_empty()),
            ];
            let Some(actual) = self.meta.get(&field) else {
                if expected.into_iter().any(|present| present) {
                    return Err(provenance_error());
                }
                continue;
            };
            let recorded = [
                actual.version.is_some(),
                actual.declaration.is_some(),
                actual.classification.is_some(),
                actual.interest_category.is_some(),
                actual.field_type.is_some(),
                actual.description.is_some(),
            ];
            if actual.is_empty() || recorded != expected {
                return Err(provenance_error());
            }
        }
        Ok(())
    }

    /// Return the recorded stamp of a declared field.
    #[must_use]
    pub fn stamp_of(&self, field: &str) -> Option<&ReplayStamp> {
        self.fields.get(field)
    }

    /// Lowest recorded field, metadata, or purpose stamp strictly above `floor`.
    #[must_use]
    pub fn min_stamp_above(&self, floor: &ReplayStamp) -> Option<ReplayStamp> {
        let meta_stamps = self.meta.values().flat_map(|entry| {
            [
                entry.version.as_ref(),
                entry.declaration.as_ref(),
                entry.classification.as_ref(),
                entry.interest_category.as_ref(),
                entry.field_type.as_ref(),
                entry.description.as_ref(),
            ]
            .into_iter()
            .flatten()
        });
        self.fields
            .values()
            .chain(self.purpose.iter())
            .chain(meta_stamps)
            .filter(|stamp| *stamp > floor)
            .min()
            .cloned()
    }

    /// Return the recorded stamp of a non-empty `purpose_statement`.
    #[must_use]
    pub fn purpose_stamp(&self, has_stored_purpose: bool) -> Option<&ReplayStamp> {
        has_stored_purpose
            .then_some(self.purpose.as_ref())
            .flatten()
    }

    /// Advance per-field provenance after a local schema put at `stamp`.
    #[must_use]
    pub fn advance_local(mut self, schema: &Schema, stamp: &ReplayStamp) -> Self {
        let mut seen = std::collections::BTreeSet::new();
        let current_fields: std::collections::BTreeSet<_> = schema
            .fields
            .iter()
            .flatten()
            .chain(schema.field_types.keys())
            .cloned()
            .collect();
        self.fields
            .retain(|field, _| current_fields.contains(field));
        self.meta.retain(|field, _| current_fields.contains(field));
        self.deferred_keys
            .retain(|field, _| current_fields.contains(field));
        for field in schema
            .fields
            .iter()
            .flatten()
            .chain(schema.field_types.keys())
        {
            if !seen.insert(field) {
                continue;
            }
            let previous = self.fields.get(field);
            if previous.is_none_or(|prev| stamp > prev) {
                self.fields.insert(field.clone(), stamp.clone());
                self.deferred_keys.remove(field);
            }
            let entry = self.meta.entry(field.clone()).or_default();
            bump_meta(
                &mut entry.version,
                schema.field_versions.contains_key(field),
                stamp,
            );
            bump_meta(
                &mut entry.declaration,
                schema.field_declarations.contains_key(field),
                stamp,
            );
            bump_meta(
                &mut entry.classification,
                schema.field_classifications.contains_key(field),
                stamp,
            );
            bump_meta(
                &mut entry.interest_category,
                schema.field_interest_categories.contains_key(field),
                stamp,
            );
            bump_meta(
                &mut entry.field_type,
                *schema.get_field_type(field) != FieldValueType::Any,
                stamp,
            );
            bump_meta(
                &mut entry.description,
                schema
                    .field_descriptions
                    .get(field)
                    .is_some_and(|text| !text.is_empty()),
                stamp,
            );
            if entry.is_empty() {
                self.meta.remove(field);
            }
        }
        let has_purpose = schema
            .purpose_statement
            .as_deref()
            .is_some_and(|text| !text.is_empty());
        if has_purpose {
            if self.purpose_stamp(true).is_none_or(|prev| stamp > prev) {
                self.purpose = Some(stamp.clone());
            }
        } else {
            self.purpose = None;
        }
        self
    }
}

fn bump_meta(slot: &mut Option<ReplayStamp>, present: bool, stamp: &ReplayStamp) {
    if !present {
        *slot = None;
        return;
    }
    if slot.as_ref().is_none_or(|prev| stamp > prev) {
        *slot = Some(stamp.clone());
    }
}

fn provenance_error() -> SchemaError {
    SchemaError::InvalidData("schema field provenance does not match the stored schema".into())
}

impl From<&SchemaReplayFieldWinners> for SchemaReplayFieldWinnersRow {
    fn from(value: &SchemaReplayFieldWinners) -> Self {
        Self {
            fields: value.fields.clone(),
            purpose: value.purpose.clone(),
            deferred_keys: value
                .deferred_keys
                .iter()
                .map(|(k, v)| (k.clone(), field_key_to_row(v)))
                .collect(),
            meta: value.meta.clone(),
        }
    }
}

impl From<SchemaReplayFieldWinnersRow> for SchemaReplayFieldWinners {
    fn from(row: SchemaReplayFieldWinnersRow) -> Self {
        Self {
            fields: row.fields,
            purpose: row.purpose,
            deferred_keys: row
                .deferred_keys
                .into_iter()
                .map(|(k, v)| (k, field_key_from_row(v)))
                .collect(),
            meta: row.meta,
        }
    }
}

fn schema_fields_key(schema_name: &str) -> String {
    format!(
        "{}{}",
        dk::REPLAY_WINNER_SCHEMA_FIELDS_PREFIX,
        sha256_hex(schema_name)
    )
}

impl Metadata {
    /// Load per-field replay winners for `schema_name` without treating a
    /// missing row as an empty provenance record.
    pub(crate) async fn replay_schema_field_winners(
        &self,
        schema_name: &str,
    ) -> Res<Option<SchemaReplayFieldWinners>> {
        self.require_scope().map_err(read_err)?;
        let key = schema_fields_key(schema_name);
        self.store
            .get(key.as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| {
                serde_json::from_slice::<SchemaReplayFieldWinnersRow>(&bytes)
                    .map(SchemaReplayFieldWinners::from)
                    .map_err(read_err)
            })
            .transpose()
    }

    /// Stage updated per-field replay winners for `schema_name` in the current
    /// write scope.
    pub(crate) async fn stage_replay_schema_field_winners(
        &self,
        schema_name: &str,
        winners: &SchemaReplayFieldWinners,
    ) -> Res {
        let row = SchemaReplayFieldWinnersRow::from(winners);
        let bytes = serde_json::to_vec(&row).map_err(read_err)?;
        self.stage(vec![(schema_fields_key(schema_name), Some(bytes))])
            .await
            .map_err(read_err)
    }

    /// Remove per-field replay winners and declaration stamps when a schema is dropped.
    pub(crate) async fn clear_schema_field_winners(&self, schema_name: &str) -> Res {
        self.clear_replay_schema_declarations(schema_name).await?;
        self.stage(vec![(schema_fields_key(schema_name), None)])
            .await
            .map_err(read_err)
    }
}
