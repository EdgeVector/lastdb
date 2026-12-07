//! Per-field replay stamp provenance for additive schema superset merges.
//!
//! Each schema has one metadata row at
//! `signed-replay-winner:schema-fields:<sha256(schema)>` recording the highest
//! `ReplayStamp` that explicitly declared each field (and `purpose_statement`).
//! Preserving field-level provenance makes concurrent 3+-device schema merges
//! order-independent: merging an older field into a newer schema never promotes
//! that field's mark provenance to the newer schema's stamp.

use super::{read_err, Metadata, ReplayStamp, Res};
use crate::schema::types::{FieldValueType, Schema};
use disk_format::dto_store_replay::{
    AlternateKeyMarkRow, FieldKeyRow, FieldOrderRow, OrderByRow, OrderPartRow, OrderedFieldRow,
    SchemaReplayFieldWinnersRow,
};
use disk_format::kv as dk;
use lastdb_model::hex::sha256_hex;
use schema_types::field_keys::{
    AlternateKeyMark, FieldKey, FieldOrder, OrderBy, OrderPart, OrderedField,
};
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

    /// Return the effective stamp of `field`, falling back to `schema_fallback`
    /// for homes created before per-field provenance existed.
    #[must_use]
    pub fn stamp_of<'a>(
        &'a self,
        field: &str,
        schema_fallback: Option<&'a ReplayStamp>,
    ) -> Option<&'a ReplayStamp> {
        self.fields.get(field).or(schema_fallback)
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

    /// Return the effective stamp of `purpose_statement`, falling back to
    /// `schema_fallback` when the stored schema already carries one.
    #[must_use]
    pub fn purpose_stamp<'a>(
        &'a self,
        has_stored_purpose: bool,
        schema_fallback: Option<&'a ReplayStamp>,
    ) -> Option<&'a ReplayStamp> {
        self.purpose
            .as_ref()
            .or_else(|| has_stored_purpose.then_some(schema_fallback).flatten())
    }

    /// Advance per-field provenance after a local schema put at `stamp`.
    #[must_use]
    pub fn advance_local(
        mut self,
        schema: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stamp: &ReplayStamp,
    ) -> Self {
        let mut seen = std::collections::BTreeSet::new();
        for field in schema
            .fields
            .iter()
            .flatten()
            .chain(schema.field_types.keys())
        {
            if !seen.insert(field) {
                continue;
            }
            let fallback = self.stamp_of(field, stored_winner).cloned();
            if fallback.as_ref().is_none_or(|prev| stamp > prev) {
                self.fields.insert(field.clone(), stamp.clone());
                self.deferred_keys.remove(field);
            } else if !self.fields.contains_key(field) {
                if let Some(prev) = stored_winner {
                    self.fields.insert(field.clone(), prev.clone());
                }
            }
            let entry = self.meta.entry(field.clone()).or_default();
            bump_meta(
                &mut entry.version,
                schema.field_versions.contains_key(field),
                fallback.as_ref(),
                stamp,
            );
            bump_meta(
                &mut entry.declaration,
                schema.field_declarations.contains_key(field),
                fallback.as_ref(),
                stamp,
            );
            bump_meta(
                &mut entry.classification,
                schema.field_classifications.contains_key(field),
                fallback.as_ref(),
                stamp,
            );
            bump_meta(
                &mut entry.interest_category,
                schema.field_interest_categories.contains_key(field),
                fallback.as_ref(),
                stamp,
            );
            bump_meta(
                &mut entry.field_type,
                *schema.get_field_type(field) != FieldValueType::Any,
                fallback.as_ref(),
                stamp,
            );
            bump_meta(
                &mut entry.description,
                schema
                    .field_descriptions
                    .get(field)
                    .is_some_and(|text| !text.is_empty()),
                fallback.as_ref(),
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
        if has_purpose
            && self
                .purpose_stamp(true, stored_winner)
                .is_none_or(|prev| stamp > prev)
        {
            self.purpose = Some(stamp.clone());
        }
        self
    }
}

fn bump_meta(
    slot: &mut Option<ReplayStamp>,
    present: bool,
    field_fallback: Option<&ReplayStamp>,
    stamp: &ReplayStamp,
) {
    if !present {
        return;
    }
    let current = slot.as_ref().or(field_fallback);
    if current.is_none_or(|prev| stamp > prev) {
        *slot = Some(stamp.clone());
    } else if slot.is_none() {
        *slot = field_fallback.cloned();
    }
}

const fn order_to_row(order: FieldOrder) -> FieldOrderRow {
    match order {
        FieldOrder::Ascending => FieldOrderRow::Ascending,
        FieldOrder::LargestFirst => FieldOrderRow::LargestFirst,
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

fn field_key_to_row(key: &FieldKey) -> FieldKeyRow {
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

fn field_key_from_row(row: FieldKeyRow) -> FieldKey {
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
    /// Load per-field replay winners for `schema_name`, returning an empty map
    /// when none have been stored yet.
    pub(crate) async fn replay_schema_field_winners(
        &self,
        schema_name: &str,
    ) -> Res<SchemaReplayFieldWinners> {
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
            .map(Option::unwrap_or_default)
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
