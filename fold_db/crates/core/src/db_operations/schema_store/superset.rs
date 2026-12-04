//! Pure schema superset compatibility and deterministic replay-merge rules.
//!
//! Shared by local Declaration -> Schema reconciliation (`lastdb_node::exec::schema_declare`)
//! and remote signed-log schema replay (`lastdb_node::log_sync::personal::apply_schema`).

use crate::schema::types::{FieldValueType, Schema, SchemaError};
use schema_types::field_keys::MAX_KEYS;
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

/// Symmetrically merge `stored` and `incoming` under the additive superset rule
/// when they share the same immutable core and compatible overlapping fields.
///
/// The side with the higher `ReplayStamp` (`winner`) governs `field_keys` on
/// fields it declares (preserving explicit mark updates and removals), while
/// fields present only in `loser` retain their active `field_keys` up to
/// [`MAX_KEYS`]. Returns `Ok(None)` when the two definitions genuinely conflict.
pub(crate) fn merge_replay_schemas(
    stored: &Schema,
    incoming: &Schema,
    stored_wins: bool,
) -> Result<Option<Schema>, SchemaError> {
    let (winner, loser) = if stored_wins {
        (stored, incoming)
    } else {
        (incoming, stored)
    };
    if check_immutable_core(winner, loser).is_err() {
        return Ok(None);
    }
    let wf = field_set(winner);
    let lf = field_set(loser);
    if !overlapping_fields_compatible(winner, loser, &wf, &lf) {
        return Ok(None);
    }
    let mut merged = winner.clone();
    strip_inactive_field_keys(&mut merged);
    merge_replay_fields(&mut merged, winner, loser, &wf, &lf);
    if merged.apply_field_keys().is_err() {
        return Ok(None);
    }
    let _ = merged.recompute_identity_hash_unless_newer();
    let newer = winner
        .identity_is_newer_than_binary()
        .then_some(winner)
        .or_else(|| loser.identity_is_newer_than_binary().then_some(loser));
    if let Some(newer) = newer {
        merged.identity_hash.clone_from(&newer.identity_hash);
        merged.identity_hash_algo_version = newer.identity_hash_algo_version;
    }
    merged.ensure_field_hashes();
    if !super::replay::is_compatible_schema_update(stored, &merged)? {
        return Ok(None);
    }
    Ok(Some(merged))
}

fn overlapping_fields_compatible(
    winner: &Schema,
    loser: &Schema,
    wf: &BTreeSet<&str>,
    lf: &BTreeSet<&str>,
) -> bool {
    for &field in wf.intersection(lf) {
        let wt = winner.get_field_type(field);
        let lt = loser.get_field_type(field);
        if wt != lt && *wt != FieldValueType::Any && *lt != FieldValueType::Any {
            return false;
        }
        let wd = non_empty(winner.field_descriptions.get(field));
        let ld = non_empty(loser.field_descriptions.get(field));
        if wd.is_some() && ld.is_some() && wd != ld {
            return false;
        }
    }
    true
}

fn merge_replay_fields(
    merged: &mut Schema,
    winner: &Schema,
    loser: &Schema,
    wf: &BTreeSet<&str>,
    lf: &BTreeSet<&str>,
) {
    if !lf.is_subset(wf) || (merged.fields.is_none() && loser.fields.is_some()) {
        merged.fields = Some(wf.union(lf).copied().map(str::to_owned).collect());
    }
    if non_empty(merged.purpose_statement.as_ref()).is_none() {
        if let Some(purpose) = non_empty(loser.purpose_statement.as_ref()) {
            merged.purpose_statement = Some(purpose.to_owned());
        }
    }
    for &field in lf {
        if wf.contains(field) {
            merge_replay_overlapping(merged, winner, loser, field);
        } else {
            insert_replay_loser_field(merged, loser, field);
        }
    }
}

fn merge_replay_overlapping(merged: &mut Schema, winner: &Schema, loser: &Schema, field: &str) {
    let mut hash_stale = false;
    let wt = winner.get_field_type(field);
    let lt = loser.get_field_type(field);
    if *wt == FieldValueType::Any && *lt != FieldValueType::Any {
        merged.field_types.insert(field.to_owned(), lt.clone());
        hash_stale = true;
    }
    if non_empty(winner.field_descriptions.get(field)).is_none() {
        if let Some(desc) = non_empty(loser.field_descriptions.get(field)) {
            merged
                .field_descriptions
                .insert(field.to_owned(), desc.to_owned());
            hash_stale = true;
        }
    }
    if hash_stale {
        merged.field_hashes.remove(field);
    }
    copy_field_metadata(merged, loser, field);
}

fn insert_replay_loser_field(merged: &mut Schema, loser: &Schema, field: &str) {
    if let Some(kind) = loser.field_types.get(field) {
        merged.field_types.insert(field.to_owned(), kind.clone());
    }
    if let Some(desc) = non_empty(loser.field_descriptions.get(field)) {
        merged
            .field_descriptions
            .insert(field.to_owned(), desc.to_owned());
    }
    copy_field_metadata(merged, loser, field);
    merged.field_hashes.remove(field);
    if active_key(loser, field).is_some() && merged.field_keys.len() < MAX_KEYS {
        if let Some(mark) = loser.field_keys.get(field) {
            merged.field_keys.insert(field.to_owned(), mark.clone());
        }
    }
}
