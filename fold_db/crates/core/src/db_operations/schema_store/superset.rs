//! Pure schema superset compatibility and deterministic replay-merge rules.
//!
//! Shared by local Declaration -> Schema reconciliation (`lastdb_node::exec::schema_declare`)
//! and remote signed-log schema replay (`lastdb_node::log_sync::personal::apply_schema`).

use crate::schema::types::{FieldValueType, Schema, SchemaError};
use schema_types::record_keys::RecordKeyDefinition;
use std::collections::{BTreeSet, HashMap, HashSet};

pub const BREAKING_CHANGE: &str = "this declaration changes an existing field or the immutable core of an installed schema; declare a new schema name and copy the records explicitly";

pub const FILE_REQUIRED_IMMUTABLE: &str =
    "changing the file requirement needs a new schema identity";

/// Every field named by `schema`, uniting `fields` and `field_types` keys so
/// declarations that omit `fields` (supplying only `field_types`) preserve all
/// declared fields across merges.
#[must_use]
pub fn field_set(schema: &Schema) -> BTreeSet<&str> {
    schema
        .fields
        .iter()
        .flatten()
        .chain(schema.field_types.keys())
        .map(String::as_str)
        .collect()
}

/// Active computed alternate-key definition for `field`, if any.
#[must_use]
pub fn active_key<'a>(schema: &'a Schema, field: &str) -> Option<&'a RecordKeyDefinition> {
    schema
        .record_keys
        .as_ref()
        .and_then(|keys| keys.alternates.get(field))
}

#[must_use]
pub fn non_empty(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).filter(|text| !text.is_empty())
}

/// Remove no-op `field_keys` entries (such as `{"alternate_key": false}`) that
/// do not produce an active key in `record_keys.alternates`.
pub fn strip_inactive_field_keys(schema: &mut Schema) {
    let active: HashSet<String> = schema
        .record_keys
        .as_ref()
        .map_or_else(HashSet::new, |keys| {
            keys.alternates.keys().cloned().collect()
        });
    schema.field_keys.retain(|field, _| active.contains(field));
}

/// Verify that two schemas share the same immutable core (`owner_app_id`,
/// `descriptive_name`, `schema_type`, `file_required`, and primary key shape).
pub fn check_immutable_core(installed: &Schema, incoming: &Schema) -> Result<(), &'static str> {
    if installed.owner_app_id != incoming.owner_app_id
        || installed.descriptive_name != incoming.descriptive_name
        || installed.schema_type != incoming.schema_type
    {
        return Err(BREAKING_CHANGE);
    }
    if installed.file_required != incoming.file_required {
        return Err(FILE_REQUIRED_IMMUTABLE);
    }
    installed.check_record_keys_update(incoming)?;
    Ok(())
}

fn opt_label(value: Option<&String>) -> &str {
    value.map_or("<none>", String::as_str)
}

fn primary_key_label(schema: &Schema) -> String {
    match &schema.record_keys {
        Some(keys) => match &keys.primary.range_type {
            Some(rt) => format!("{:?}({rt})", keys.primary.kind),
            None => format!("{:?}", keys.primary.kind),
        },
        None => "<none>".to_owned(),
    }
}

/// Describe every immutable-core difference between `installed` and `incoming`.
#[must_use]
pub fn immutable_core_diffs(installed: &Schema, incoming: &Schema) -> Vec<String> {
    let mut diffs = Vec::new();
    if installed.owner_app_id != incoming.owner_app_id {
        diffs.push(format!(
            "owner_app_id changed from '{}' to '{}'",
            opt_label(installed.owner_app_id.as_ref()),
            opt_label(incoming.owner_app_id.as_ref())
        ));
    }
    if installed.descriptive_name != incoming.descriptive_name {
        diffs.push(format!(
            "descriptive_name changed from '{}' to '{}'",
            opt_label(installed.descriptive_name.as_ref()),
            opt_label(incoming.descriptive_name.as_ref())
        ));
    }
    if installed.schema_type != incoming.schema_type {
        diffs.push(format!(
            "schema_type changed from {:?} to {:?}",
            installed.schema_type, incoming.schema_type
        ));
    }
    if installed.file_required != incoming.file_required {
        diffs.push(format!(
            "file_required changed from {} to {} ({FILE_REQUIRED_IMMUTABLE})",
            installed.file_required, incoming.file_required
        ));
    }
    if installed.check_record_keys_update(incoming).is_err() {
        diffs.push(format!(
            "record_keys.primary changed from {} to {} (primary key declarations are immutable)",
            primary_key_label(installed),
            primary_key_label(incoming)
        ));
    }
    diffs
}

/// Describe every incompatible overlapping-field change between `installed` and `incoming`
/// (`field_type` other than `Any` narrowing, and conflicting non-empty `field_descriptions`).
#[must_use]
pub fn overlapping_field_diffs(installed: &Schema, incoming: &Schema) -> Vec<String> {
    let sf = field_set(installed);
    let pf = field_set(incoming);
    let mut diffs = Vec::new();
    for &field in sf.intersection(&pf) {
        let st = installed.get_field_type(field);
        let pt = incoming.get_field_type(field);
        let retyped = *st == FieldValueType::Any && *pt != FieldValueType::Any;
        if st != pt && !retyped {
            diffs.push(format!("field '{field}' changed type from {st} to {pt}"));
        }
        let sd = non_empty(installed.field_descriptions.get(field));
        let pd = non_empty(incoming.field_descriptions.get(field));
        if let (Some(old_desc), Some(new_desc)) = (sd, pd) {
            if old_desc != new_desc {
                diffs.push(format!(
                    "field '{field}' description changed from {old_desc:?} to {new_desc:?} (field descriptions are part of the immutable schema identity)"
                ));
            }
        }
    }
    diffs
}

/// All immutable-core and overlapping-field incompatibilities between `installed` and `incoming`.
#[must_use]
pub fn incompatible_declaration_diffs(installed: &Schema, incoming: &Schema) -> Vec<String> {
    let mut diffs = immutable_core_diffs(installed, incoming);
    diffs.extend(overlapping_field_diffs(installed, incoming));
    diffs
}

/// Copy optional per-field metadata maps from `incoming` into `merged` where missing.
pub fn copy_field_metadata(merged: &mut Schema, incoming: &Schema, field: &str) {
    copy_missing(&mut merged.field_versions, &incoming.field_versions, field);
    copy_missing(
        &mut merged.field_declarations,
        &incoming.field_declarations,
        field,
    );
    copy_missing(
        &mut merged.field_classifications,
        &incoming.field_classifications,
        field,
    );
    copy_missing(
        &mut merged.field_interest_categories,
        &incoming.field_interest_categories,
        field,
    );
}

fn copy_missing<V: Clone>(dst: &mut HashMap<String, V>, src: &HashMap<String, V>, field: &str) {
    if let Some(value) = src.get(field) {
        dst.entry(field.to_owned()).or_insert_with(|| value.clone());
    }
}

/// The one rule for an in-place update of an installed schema. The primary
/// key stays (see `RecordKeys::check_update`). Fields can be added, not
/// removed or incompatibly retyped (`Any` may narrow to a concrete type).
/// The marks of fields are free to change: LastDB fills those keys.
pub fn require_compatible_schema_update(
    existing: &Schema,
    next: &Schema,
) -> Result<(), SchemaError> {
    existing
        .check_record_keys_update(next)
        .map_err(|e| SchemaError::InvalidData(e.into()))?;
    if existing.schema_type != next.schema_type {
        return Err(SchemaError::InvalidData(
            schema_types::record_keys::KEYS_IMMUTABLE.into(),
        ));
    }
    if existing.file_required != next.file_required {
        return Err(SchemaError::InvalidData(FILE_REQUIRED_IMMUTABLE.into()));
    }
    let same_or_narrowed =
        |old: &FieldValueType, new: &FieldValueType| old == new || *old == FieldValueType::Any;
    let next_fields: HashSet<&str> = next.fields.iter().flatten().map(String::as_str).collect();
    for field in existing.fields.iter().flatten() {
        if !next_fields.contains(field.as_str()) {
            return Err(SchemaError::InvalidData(format!(
                "existing field '{field}' cannot be removed from schema '{}'; declare a new schema and copy explicitly",
                existing.name
            )));
        }
        if !same_or_narrowed(existing.get_field_type(field), next.get_field_type(field)) {
            return Err(SchemaError::InvalidData(format!(
                "existing field '{field}' cannot change type in schema '{}'; declare a new schema and copy explicitly",
                existing.name
            )));
        }
    }
    for (field, existing_type) in &existing.field_types {
        if (!next_fields.contains(field.as_str()) && !next.field_types.contains_key(field))
            || !same_or_narrowed(existing_type, next.get_field_type(field))
        {
            return Err(SchemaError::InvalidData(format!(
                "existing field '{field}' cannot be removed or change type in schema '{}'; declare a new schema and copy explicitly",
                existing.name
            )));
        }
    }
    Ok(())
}
