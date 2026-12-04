//! Reconcile merged schema fields, marks, metadata, and purpose against a rising
//! schema replay fence so stream arrival order never leaves pre-fence fields behind.

use super::superset::{active_key, field_set, non_empty};
use crate::schema::types::{FieldValueType, Schema, SchemaError};
use crate::storage::format::metadata::{ReplayStamp, SchemaReplayFieldWinners};
use schema_types::field_keys::{FieldKey, MAX_KEYS};
use std::collections::{BTreeSet, HashSet};

/// Remove fields, marks, inherited field types/descriptions, optional field
/// metadata, and `purpose_statement` whose winning provenance stamp is at or
/// below `fence`.
///
/// Returns `Ok(None)` when `stored_winner <= fence` or nothing in `stored`
/// originated at or below `fence`.
pub(crate) fn prune_fenced_schema(
    stored: &Schema,
    stored_winner: Option<&ReplayStamp>,
    stored_fields: &SchemaReplayFieldWinners,
    fence: &ReplayStamp,
) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
    if stored_winner.is_none_or(|winner| winner <= fence) {
        return Ok(None);
    }
    let all_fields = field_set(stored);
    let pruned_names: HashSet<&str> = all_fields
        .iter()
        .copied()
        .filter(|field| {
            stored_fields
                .stamp_of(field, stored_winner)
                .is_some_and(|st| st <= fence)
        })
        .collect();
    if pruned_names.len() == all_fields.len() && !all_fields.is_empty() {
        return Ok(None);
    }
    let mut pruned = stored.clone();
    let mut next = stored_fields.clone();
    for &field in &pruned_names {
        remove_field(&mut pruned, &mut next, field);
    }
    if let Some(fields) = &mut pruned.fields {
        fields.retain(|field| !pruned_names.contains(field.as_str()));
    }
    for &field in &all_fields {
        if !pruned_names.contains(field) {
            prune_field_meta(&mut pruned, &mut next, field, fence);
        }
    }
    reconcile_field_keys(&mut pruned, &mut next, &all_fields, &pruned_names);
    let has_purpose = non_empty(pruned.purpose_statement.as_ref()).is_some();
    if next
        .purpose_stamp(has_purpose, stored_winner)
        .is_some_and(|st| st <= fence)
    {
        pruned.purpose_statement = None;
        next.purpose = None;
    }
    pruned
        .apply_field_keys()
        .map_err(SchemaError::InvalidData)?;
    if pruned == *stored && next == *stored_fields {
        return Ok(None);
    }
    let _ = pruned.recompute_identity_hash_unless_newer();
    if stored.identity_is_newer_than_binary() {
        pruned.identity_hash.clone_from(&stored.identity_hash);
        pruned.identity_hash_algo_version = stored.identity_hash_algo_version;
    }
    pruned.ensure_field_hashes();
    pruned.validate()?;
    Ok(Some((pruned, next)))
}

fn remove_field(pruned: &mut Schema, next: &mut SchemaReplayFieldWinners, field: &str) {
    pruned.field_types.remove(field);
    pruned.field_descriptions.remove(field);
    pruned.field_hashes.remove(field);
    pruned.field_keys.remove(field);
    pruned.field_versions.remove(field);
    pruned.field_declarations.remove(field);
    pruned.field_classifications.remove(field);
    pruned.field_interest_categories.remove(field);
    next.fields.remove(field);
    next.meta.remove(field);
    next.deferred_keys.remove(field);
}

fn prune_field_meta(
    pruned: &mut Schema,
    next: &mut SchemaReplayFieldWinners,
    field: &str,
    fence: &ReplayStamp,
) {
    let Some(entry) = next.meta.get_mut(field) else {
        return;
    };
    if entry.version.as_ref().is_some_and(|st| st <= fence) {
        entry.version = None;
        pruned.field_versions.remove(field);
        pruned.field_hashes.remove(field);
    }
    if entry.declaration.as_ref().is_some_and(|st| st <= fence) {
        entry.declaration = None;
        pruned.field_declarations.remove(field);
    }
    if entry.classification.as_ref().is_some_and(|st| st <= fence) {
        entry.classification = None;
        pruned.field_classifications.remove(field);
    }
    if entry
        .interest_category
        .as_ref()
        .is_some_and(|st| st <= fence)
    {
        entry.interest_category = None;
        pruned.field_interest_categories.remove(field);
    }
    if entry.field_type.as_ref().is_some_and(|st| st <= fence) {
        entry.field_type = None;
        if pruned
            .fields
            .as_ref()
            .is_some_and(|fields| fields.iter().any(|name| name == field))
        {
            pruned.field_types.remove(field);
        } else {
            pruned
                .field_types
                .insert(field.to_owned(), FieldValueType::Any);
        }
        pruned.field_hashes.remove(field);
    }
    if entry.description.as_ref().is_some_and(|st| st <= fence) {
        entry.description = None;
        pruned.field_descriptions.remove(field);
        pruned.field_hashes.remove(field);
    }
    if entry.is_empty() {
        next.meta.remove(field);
    }
}

fn reconcile_field_keys(
    pruned: &mut Schema,
    next: &mut SchemaReplayFieldWinners,
    all_fields: &BTreeSet<&str>,
    pruned_names: &HashSet<&str>,
) {
    let mut active_marks: Vec<(String, FieldKey)> = Vec::new();
    for &field in all_fields {
        if pruned_names.contains(field) {
            continue;
        }
        let mark = active_key(pruned, field)
            .and_then(|_| pruned.field_keys.get(field))
            .or_else(|| next.deferred_keys.get(field))
            .cloned();
        if let Some(mark) = mark {
            active_marks.push((field.to_owned(), mark));
        }
    }
    pruned.field_keys.clear();
    next.deferred_keys.clear();
    if active_marks.len() > MAX_KEYS {
        active_marks.sort_by(|a, b| {
            next.fields
                .get(&b.0)
                .cmp(&next.fields.get(&a.0))
                .then_with(|| a.0.cmp(&b.0))
        });
        for (field, mark) in active_marks.drain(MAX_KEYS..) {
            next.deferred_keys.insert(field, mark);
        }
    }
    for (field, mark) in active_marks {
        pruned.field_keys.insert(field, mark);
    }
}
