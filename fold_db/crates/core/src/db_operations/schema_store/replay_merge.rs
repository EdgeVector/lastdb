//! Order-independent additive superset merge for remote schema replay.
//!
//! Each field's mark (or absence of a mark) and metadata are governed by the
//! highest [`ReplayStamp`] that explicitly declared that field, tracked in
//! [`SchemaReplayFieldWinners`]. Keeping field-level provenance ensures that
//! merging any number of concurrent compatible schema definitions converges to
//! the exact same [`Schema`] regardless of stream arrival order.

use super::superset::{active_key, check_immutable_core, field_set, non_empty};
use crate::schema::types::{FieldValueType, Schema, SchemaError};
use crate::storage::format::metadata::{FieldMetaStamps, ReplayStamp, SchemaReplayFieldWinners};
use schema_types::field_keys::{FieldKey, MAX_KEYS};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Build per-field replay provenance for a freshly installed remote schema.
#[must_use]
pub(crate) fn replay_field_winners_for(
    schema: &Schema,
    stamp: &ReplayStamp,
) -> SchemaReplayFieldWinners {
    SchemaReplayFieldWinners::from_schema(schema, stamp)
}

/// Symmetrically merge `stored` and `incoming` under the additive superset rule
/// with per-field `ReplayStamp` provenance so repeated merges of any number of
/// concurrent compatible declarations are order-independent.
///
/// Returns `Ok(None)` when the immutable core or overlapping fields genuinely
/// conflict.
pub(crate) fn merge_replay_schemas(
    stored: &Schema,
    incoming: &Schema,
    stored_winner: Option<&ReplayStamp>,
    stored_fields: &SchemaReplayFieldWinners,
    incoming_stamp: &ReplayStamp,
) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
    if check_immutable_core(stored, incoming).is_err() {
        return Ok(None);
    }
    let sf = field_set(stored);
    let inf = field_set(incoming);
    if !overlapping_fields_compatible(stored, incoming, &sf, &inf) {
        return Ok(None);
    }
    let stored_wins_schema = stored_winner.is_some_and(|w| w >= incoming_stamp);
    let (schema_winner, schema_loser) = if stored_wins_schema {
        (stored, incoming)
    } else {
        (incoming, stored)
    };
    let mut merged = schema_winner.clone();
    merged.field_keys.clear();
    let ctx = ReplayMergeCtx {
        stored,
        incoming,
        sf,
        inf,
        stored_winner,
        stored_fields,
        incoming_stamp,
        stored_wins_schema,
    };
    let next_winners = ctx.apply(&mut merged);
    if merged.apply_field_keys().is_err() {
        return Ok(None);
    }
    let _ = merged.recompute_identity_hash_unless_newer();
    let newer = schema_winner
        .identity_is_newer_than_binary()
        .then_some(schema_winner)
        .or_else(|| {
            schema_loser
                .identity_is_newer_than_binary()
                .then_some(schema_loser)
        });
    if let Some(newer) = newer {
        merged.identity_hash.clone_from(&newer.identity_hash);
        merged.identity_hash_algo_version = newer.identity_hash_algo_version;
    }
    merged.ensure_field_hashes();
    if !super::replay::is_compatible_schema_update(stored, &merged)? {
        return Ok(None);
    }
    Ok(Some((merged, next_winners)))
}

struct ReplayMergeCtx<'a> {
    stored: &'a Schema,
    incoming: &'a Schema,
    sf: BTreeSet<&'a str>,
    inf: BTreeSet<&'a str>,
    stored_winner: Option<&'a ReplayStamp>,
    stored_fields: &'a SchemaReplayFieldWinners,
    incoming_stamp: &'a ReplayStamp,
    stored_wins_schema: bool,
}

impl ReplayMergeCtx<'_> {
    fn incoming_wins_field(&self, field: &str) -> bool {
        if !self.inf.contains(field) {
            return false;
        }
        if !self.sf.contains(field) {
            return true;
        }
        self.stored_fields
            .stamp_of(field, self.stored_winner)
            .is_none_or(|st| self.incoming_stamp > st)
    }

    fn apply(&self, merged: &mut Schema) -> SchemaReplayFieldWinners {
        let schema_winner = if self.stored_wins_schema {
            self.stored
        } else {
            self.incoming
        };
        let (wf, lf, loser_has_fields) = if self.stored_wins_schema {
            (&self.sf, &self.inf, self.incoming.fields.is_some())
        } else {
            (&self.inf, &self.sf, self.stored.fields.is_some())
        };
        if !lf.is_subset(wf) || (merged.fields.is_none() && loser_has_fields) {
            merged.fields = Some(
                self.sf
                    .union(&self.inf)
                    .copied()
                    .map(str::to_owned)
                    .collect(),
            );
        }
        let mut next_fields = BTreeMap::new();
        let mut next_meta = BTreeMap::new();
        let mut active_marks: Vec<(&str, &FieldKey)> = Vec::new();
        for &field in self.sf.union(&self.inf) {
            let inc_wins = self.incoming_wins_field(field);
            let (winner, loser) = if inc_wins {
                (
                    self.incoming,
                    self.sf.contains(field).then_some(self.stored),
                )
            } else {
                (
                    self.stored,
                    self.inf.contains(field).then_some(self.incoming),
                )
            };
            let stamp = if inc_wins {
                Some(self.incoming_stamp.clone())
            } else {
                self.stored_fields
                    .stamp_of(field, self.stored_winner)
                    .cloned()
            };
            if let Some(stamp) = stamp {
                next_fields.insert(field.to_owned(), stamp);
            }
            let meta_stamps = self.merge_field_data(merged, schema_winner, winner, loser, field);
            if !meta_stamps.is_empty() {
                next_meta.insert(field.to_owned(), meta_stamps);
            }
            let winning_mark = if inc_wins {
                active_key(self.incoming, field).and_then(|_| self.incoming.field_keys.get(field))
            } else {
                active_key(self.stored, field)
                    .and_then(|_| self.stored.field_keys.get(field))
                    .or_else(|| self.stored_fields.deferred_keys.get(field))
            };
            if let Some(mark) = winning_mark {
                active_marks.push((field, mark));
            }
        }
        let mut deferred_keys = BTreeMap::new();
        if active_marks.len() > MAX_KEYS {
            active_marks.sort_by(|a, b| {
                next_fields
                    .get(b.0)
                    .cmp(&next_fields.get(a.0))
                    .then_with(|| a.0.cmp(b.0))
            });
            for (field, mark) in active_marks.drain(MAX_KEYS..) {
                deferred_keys.insert(field.to_owned(), mark.clone());
            }
        }
        for (field, mark) in active_marks {
            merged.field_keys.insert(field.to_owned(), mark.clone());
        }
        let purpose = self.merge_purpose(merged);
        SchemaReplayFieldWinners {
            fields: next_fields,
            purpose,
            deferred_keys,
            meta: next_meta,
        }
    }

    fn merge_field_data(
        &self,
        merged: &mut Schema,
        schema_winner: &Schema,
        winner: &Schema,
        loser: Option<&Schema>,
        field: &str,
    ) -> FieldMetaStamps {
        let wt = winner.get_field_type(field);
        let narrowed = (*wt == FieldValueType::Any)
            .then(|| loser.map(|s| s.get_field_type(field)))
            .flatten()
            .filter(|lt| **lt != FieldValueType::Any);
        if let Some(kind) = narrowed.or_else(|| winner.field_types.get(field)) {
            merged.field_types.insert(field.to_owned(), kind.clone());
        } else {
            merged.field_types.remove(field);
        }
        if let Some(desc) = non_empty(winner.field_descriptions.get(field))
            .or_else(|| loser.and_then(|s| non_empty(s.field_descriptions.get(field))))
        {
            merged
                .field_descriptions
                .insert(field.to_owned(), desc.to_owned());
        } else {
            merged.field_descriptions.remove(field);
        }
        let meta_stamps = self.merge_field_metadata(merged, field);
        let type_changed = merged.get_field_type(field) != schema_winner.get_field_type(field);
        let desc_changed = non_empty(merged.field_descriptions.get(field))
            != non_empty(schema_winner.field_descriptions.get(field));
        let ver_changed = merged.field_versions.get(field).copied().unwrap_or(1)
            != schema_winner
                .field_versions
                .get(field)
                .copied()
                .unwrap_or(1);
        if type_changed || desc_changed || ver_changed || !merged.field_hashes.contains_key(field) {
            merged.field_hashes.remove(field);
        }
        meta_stamps
    }

    fn merge_field_metadata(&self, merged: &mut Schema, field: &str) -> FieldMetaStamps {
        let meta = self.stored_fields.meta.get(field);
        let (in_s, in_i) = (self.sf.contains(field), self.inf.contains(field));
        let fallback = in_s
            .then(|| self.stored_fields.stamp_of(field, self.stored_winner))
            .flatten();
        let concrete =
            |s: &Schema, has: bool| has && *s.get_field_type(field) != FieldValueType::Any;
        let has_desc =
            |s: &Schema, has: bool| has && non_empty(s.field_descriptions.get(field)).is_some();
        FieldMetaStamps {
            version: self.merge_meta_slot(
                &mut merged.field_versions,
                (
                    self.stored.field_versions.get(field),
                    self.incoming.field_versions.get(field),
                ),
                meta.and_then(|m| m.version.as_ref()).or(fallback),
                field,
            ),
            declaration: self.merge_meta_slot(
                &mut merged.field_declarations,
                (
                    self.stored.field_declarations.get(field),
                    self.incoming.field_declarations.get(field),
                ),
                meta.and_then(|m| m.declaration.as_ref()).or(fallback),
                field,
            ),
            classification: self.merge_meta_slot(
                &mut merged.field_classifications,
                (
                    self.stored.field_classifications.get(field),
                    self.incoming.field_classifications.get(field),
                ),
                meta.and_then(|m| m.classification.as_ref()).or(fallback),
                field,
            ),
            interest_category: self.merge_meta_slot(
                &mut merged.field_interest_categories,
                (
                    self.stored.field_interest_categories.get(field),
                    self.incoming.field_interest_categories.get(field),
                ),
                meta.and_then(|m| m.interest_category.as_ref()).or(fallback),
                field,
            ),
            field_type: self.merge_present_stamp(
                concrete(self.stored, in_s),
                concrete(self.incoming, in_i),
                meta.and_then(|m| m.field_type.as_ref()).or(fallback),
            ),
            description: self.merge_present_stamp(
                has_desc(self.stored, in_s),
                has_desc(self.incoming, in_i),
                meta.and_then(|m| m.description.as_ref()).or(fallback),
            ),
        }
    }

    fn merge_present_stamp(
        &self,
        stored_present: bool,
        incoming_present: bool,
        s_stamp: Option<&ReplayStamp>,
    ) -> Option<ReplayStamp> {
        match (stored_present, incoming_present) {
            (true, true) => Some(match s_stamp {
                Some(st) if st > self.incoming_stamp => st.clone(),
                _ => self.incoming_stamp.clone(),
            }),
            (true, false) => s_stamp.cloned(),
            (false, true) => Some(self.incoming_stamp.clone()),
            (false, false) => None,
        }
    }

    fn merge_meta_slot<V: Clone>(
        &self,
        dst: &mut HashMap<String, V>,
        vals: (Option<&V>, Option<&V>),
        s_stamp: Option<&ReplayStamp>,
        field: &str,
    ) -> Option<ReplayStamp> {
        match vals {
            (Some(s), Some(i)) => {
                if s_stamp.is_none_or(|st| self.incoming_stamp > st) {
                    dst.insert(field.to_owned(), i.clone());
                    Some(self.incoming_stamp.clone())
                } else {
                    dst.insert(field.to_owned(), s.clone());
                    s_stamp.cloned()
                }
            }
            (Some(s), None) => {
                dst.insert(field.to_owned(), s.clone());
                s_stamp.cloned()
            }
            (None, Some(i)) => {
                dst.insert(field.to_owned(), i.clone());
                Some(self.incoming_stamp.clone())
            }
            (None, None) => {
                dst.remove(field);
                None
            }
        }
    }

    fn merge_purpose(&self, merged: &mut Schema) -> Option<ReplayStamp> {
        let sp = non_empty(self.stored.purpose_statement.as_ref());
        let ip = non_empty(self.incoming.purpose_statement.as_ref());
        let sp_stamp = self
            .stored_fields
            .purpose_stamp(sp.is_some(), self.stored_winner);
        match (sp, ip) {
            (Some(s), Some(i)) => {
                if sp_stamp.is_none_or(|st| self.incoming_stamp > st) {
                    merged.purpose_statement = Some(i.to_owned());
                    Some(self.incoming_stamp.clone())
                } else {
                    merged.purpose_statement = Some(s.to_owned());
                    sp_stamp.cloned()
                }
            }
            (Some(s), None) => {
                merged.purpose_statement = Some(s.to_owned());
                sp_stamp.cloned()
            }
            (None, Some(i)) => {
                merged.purpose_statement = Some(i.to_owned());
                Some(self.incoming_stamp.clone())
            }
            (None, None) => {
                merged.purpose_statement = None;
                None
            }
        }
    }
}

fn overlapping_fields_compatible(
    left: &Schema,
    right: &Schema,
    lf: &BTreeSet<&str>,
    rf: &BTreeSet<&str>,
) -> bool {
    for &field in lf.intersection(rf) {
        let lt = left.get_field_type(field);
        let rt = right.get_field_type(field);
        if lt != rt && *lt != FieldValueType::Any && *rt != FieldValueType::Any {
            return false;
        }
        let ld = non_empty(left.field_descriptions.get(field));
        let rd = non_empty(right.field_descriptions.get(field));
        if ld.is_some() && rd.is_some() && ld != rd {
            return false;
        }
    }
    true
}
