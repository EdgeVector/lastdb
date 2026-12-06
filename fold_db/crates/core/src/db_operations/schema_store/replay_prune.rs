//! Reconcile merged schema fields, marks, metadata, and purpose against a rising
//! schema replay fence so stream arrival order never leaves pre-fence fields behind.

use super::superset::{active_key, check_immutable_core, field_set, non_empty};
use crate::schema::types::{FieldValueType, Schema, SchemaError};
use crate::storage::format::metadata::{ReplayStamp, SchemaReplayFieldWinners};
use schema_types::field_keys::{FieldKey, MAX_KEYS};
use std::collections::{BTreeSet, HashSet};

/// When `incoming` conflicts only with contributions inherited from declarations
/// strictly older than both `stored_winner` and `incoming_stamp`, prune those
/// older contributions at the highest conflicting stamp `fence`, merge
/// `incoming` into the pruned schema, and return `Some((merged, winners, fence))`.
///
/// Returns `Ok(None)` when `incoming` conflicts with the immutable core or with
/// any field, concrete type, description, or key profile stamped at or above
/// `min(stored_winner, incoming_stamp)`.
pub(crate) fn resolve_fenced_merge(
    stored: &Schema,
    incoming: &Schema,
    stored_winner: Option<&ReplayStamp>,
    stored_fields: &SchemaReplayFieldWinners,
    incoming_stamp: &ReplayStamp,
) -> Result<Option<(Schema, SchemaReplayFieldWinners, ReplayStamp)>, SchemaError> {
    let Some(winner) = stored_winner else {
        return Ok(None);
    };
    if check_immutable_core(stored, incoming).is_err() {
        return Ok(None);
    }
    let cap = winner.min(incoming_stamp);
    let Some(fence) =
        conflicting_inherited_fence(stored, incoming, stored_winner, stored_fields, cap)
    else {
        return Ok(None);
    };
    let Some((pruned, pruned_fields)) =
        prune_fenced_schema(stored, stored_winner, stored_fields, &fence)?
    else {
        return Ok(None);
    };
    let Some((merged, merged_fields)) = super::replay_merge::merge_replay_schemas(
        &pruned,
        incoming,
        stored_winner,
        &pruned_fields,
        incoming_stamp,
    )?
    else {
        return Ok(None);
    };
    Ok(Some((merged, merged_fields, fence)))
}

fn conflicting_inherited_fence(
    stored: &Schema,
    incoming: &Schema,
    stored_winner: Option<&ReplayStamp>,
    stored_fields: &SchemaReplayFieldWinners,
    cap: &ReplayStamp,
) -> Option<ReplayStamp> {
    let sf = field_set(stored);
    let inf = field_set(incoming);
    let mut max_conflict: Option<ReplayStamp> = None;
    for &field in sf.intersection(&inf) {
        let meta = stored_fields.meta.get(field);
        let fallback = stored_fields.stamp_of(field, stored_winner);
        let lt = stored.get_field_type(field);
        let rt = incoming.get_field_type(field);
        if lt != rt && *lt != FieldValueType::Any && *rt != FieldValueType::Any {
            let st = meta.and_then(|m| m.field_type.as_ref()).or(fallback)?;
            if st >= cap {
                return None;
            }
            bump_max(&mut max_conflict, st);
        }
        let ld = non_empty(stored.field_descriptions.get(field));
        let rd = non_empty(incoming.field_descriptions.get(field));
        if ld.is_some() && rd.is_some() && ld != rd {
            let st = meta.and_then(|m| m.description.as_ref()).or(fallback)?;
            if st >= cap {
                return None;
            }
            bump_max(&mut max_conflict, st);
        }
        if let (Some(sk), Some(ik)) = (active_key(stored, field), active_key(incoming, field)) {
            if sk.range_profile().ok() != ik.range_profile().ok() {
                let type_stamp = (sk.range_type.as_ref() == Some(lt) && *lt != FieldValueType::Any)
                    .then(|| meta.and_then(|m| m.field_type.as_ref()))
                    .flatten();
                let st = type_stamp.or(fallback)?;
                if st >= cap {
                    return None;
                }
                bump_max(&mut max_conflict, st);
            }
        }
    }
    max_conflict
}

fn bump_max(slot: &mut Option<ReplayStamp>, stamp: &ReplayStamp) {
    if slot.as_ref().is_none_or(|cur| stamp > cur) {
        *slot = Some(stamp.clone());
    }
}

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
