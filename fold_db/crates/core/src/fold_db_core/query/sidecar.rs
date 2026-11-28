//! Reads through an alternate key that the local sidecar declares.
//!
//! The read first waits until the sidecar holds every change up to the change
//! list head of its own view, so the sidecar is never older than the view. It
//! can be newer. Each entry is then checked against the record in the view:
//! the key value is computed again from the record's fields.
//!
//! - It matches the entry: the record is kept.
//! - The record is absent or not live in the view, or its value in the view
//!   lies outside the requested range: the record did not match in the view,
//!   so the entry is left out.
//! - Its value in the view is another value inside the requested range: the
//!   record moved inside the range after the view was taken, and its entry
//!   for the view's value is gone. The page cannot be complete in this view,
//!   so the caller reads it again in a new view.
//!
//! Every record in a reply comes from the one view of that try. A record that
//! matched in the view but was deleted, or moved out of the requested range,
//! after the view was taken is left out.

use super::alternate::{parse_alternate_cursor, CheckedEntries};
use super::QueryExecutor;
use crate::alternate_keys::{self, AlternateEntry};
use crate::fold_db_core::alt_keys::{rows, PAGE_FILTERED};
use crate::schema::types::{KeyValue, Query, QueryCursor, Schema, SchemaError};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_value::StoredRecord;
use schema_types::alternate_key_recipe::{AlternateKeyRecipe, KeyOutcome};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Most sidecar pages one call reads to fill its page.
const MAX_ROUNDS: usize = 16;
/// Entries one count step reads.
const COUNT_PAGE: usize = 128;

/// The key a read goes through, and the rows of the requested range.
struct Target<'a> {
    schema: &'a str,
    name: &'a str,
    recipe: &'a AlternateKeyRecipe,
    /// The first row of the requested range, after any cursor.
    from: Vec<u8>,
    end: Vec<u8>,
}

/// What the check of one entry against the record in the view found.
enum Check {
    Keep,
    LeaveOut,
    /// The record moved inside the requested range after the view was taken.
    Moved,
}

/// The entries that still match their records.
#[derive(Default)]
struct Matched {
    entries: Vec<AlternateEntry>,
    records: HashMap<KeyValue, Arc<StoredRecord>>,
    /// No sidecar row is left in the range.
    exhausted: bool,
    /// The first row after the last one examined.
    next: Vec<u8>,
    /// The last entry examined, kept or left out.
    last: Option<AlternateEntry>,
    /// A record moved inside the requested range; see [`Check::Moved`].
    moved: bool,
}

impl QueryExecutor {
    pub(super) async fn sidecar_entries(
        &self,
        schema: &Schema,
        name: &str,
        recipe: &AlternateKeyRecipe,
        mut query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<Option<CheckedEntries>, SchemaError> {
        query.key_name = None;
        let filter = query
            .filter
            .take()
            .ok_or_else(|| alternate_keys::invalid("alternate filter is absent"))?;
        let spec = serde_json::to_vec(&(&schema.name, name, recipe, &filter))
            .map_err(|_| alternate_keys::invalid("invalid alternate comparison"))?;
        let comparison = format!("ak3:{}", sha256_hex(spec));
        let after = parse_alternate_cursor(cursor, &comparison)?;
        self.sidecar_caught_up().await?;
        let (mut start, end) = rows::entry_bounds(&schema.name, name, &filter)?;
        if let Some(after) = &after {
            let at = rows::ak_key(&schema.name, name, &after.matched, &after.primary).into_bytes();
            if at < start || at >= end {
                return Err(alternate_keys::invalid(
                    "alternate cursor is outside the requested key range",
                ));
            }
            start = at;
            start.push(0);
        }
        let target = Target {
            schema: &schema.name,
            name,
            recipe,
            from: start.clone(),
            end,
        };
        let mut found = self
            .matching_entries(&target, &query, start, limit.saturating_add(1))
            .await?;
        if found.moved {
            return Ok(None);
        }
        let has_more = found.entries.len() > limit || !found.exhausted;
        // A full page continues after its last entry. A short page continues
        // after the last entry examined, so a page of entries that no longer
        // match is empty and still moves the cursor.
        let resume = if found.entries.len() > limit {
            limit
                .checked_sub(1)
                .map_or_else(|| after.clone(), |i| found.entries.get(i).cloned())
        } else {
            found.last.take()
        };
        found.entries.truncate(limit);
        if has_more && resume.is_none() {
            return Err(SchemaError::Blocked(PAGE_FILTERED.into()));
        }
        let kept: HashSet<&KeyValue> = found.entries.iter().map(|e| &e.primary).collect();
        found.records.retain(|key, _| kept.contains(key));
        Ok(Some(CheckedEntries {
            entries: found.entries,
            records: found.records,
            has_more,
            comparison,
            resume,
        }))
    }

    pub(super) async fn sidecar_count(
        &self,
        schema: &Schema,
        name: &str,
        recipe: &AlternateKeyRecipe,
        query: &Query,
    ) -> Result<Option<usize>, SchemaError> {
        let filter = query
            .filter
            .as_ref()
            .ok_or_else(|| alternate_keys::invalid("alternate count requires a key"))?;
        self.sidecar_caught_up().await?;
        let (mut start, end) = rows::entry_bounds(&schema.name, name, filter)?;
        let mut primary = query.clone();
        (primary.key_name, primary.filter) = (None, None);
        let target = Target {
            schema: &schema.name,
            name,
            recipe,
            from: start.clone(),
            end,
        };
        let mut count = 0usize;
        loop {
            let found = self
                .matching_entries(&target, &primary, start, COUNT_PAGE)
                .await?;
            if found.moved {
                return Ok(None);
            }
            count = count
                .checked_add(found.entries.len())
                .ok_or_else(|| alternate_keys::invalid("alternate count overflow"))?;
            if found.exhausted {
                return Ok(Some(count));
            }
            start = found.next;
        }
    }

    /// Wait until the sidecar holds every change of this read's view.
    async fn sidecar_caught_up(&self) -> Result<(), SchemaError> {
        let head = self.db_ops.changes_after(0, 0, &[]).await?;
        self.alt_keys.wait_caught_up(&head.id, head.head).await
    }

    /// Up to `want` entries from `start` whose records in the view give their
    /// key value. It stops at the first record that moved.
    async fn matching_entries(
        &self,
        target: &Target<'_>,
        query: &Query,
        mut start: Vec<u8>,
        want: usize,
    ) -> Result<Matched, SchemaError> {
        let mut out = Matched::default();
        for _ in 0..MAX_ROUNDS {
            let ask = want - out.entries.len();
            let found = self
                .alt_keys
                .entries(start.clone(), target.end.clone(), ask)
                .await?;
            out.exhausted = found.len() < ask;
            if let Some(last) = found.last() {
                out.last = Some(last.clone());
                start = rows::ak_key(target.schema, target.name, &last.matched, &last.primary)
                    .into_bytes();
                start.push(0);
            }
            let records = self.primary_records(query.clone(), &found).await?;
            for entry in found {
                let record = records.get(&entry.primary);
                match check(target, record.map(Arc::as_ref), &entry) {
                    Check::Keep => {}
                    Check::LeaveOut => continue,
                    Check::Moved => {
                        out.moved = true;
                        return Ok(out);
                    }
                }
                if let Some(record) = record {
                    out.records
                        .insert(entry.primary.clone(), Arc::clone(record));
                    out.entries.push(entry);
                }
            }
            if out.exhausted || out.entries.len() >= want {
                break;
            }
        }
        out.next = start;
        Ok(out)
    }
}

/// Check one entry against its record in the view.
fn check(target: &Target<'_>, record: Option<&StoredRecord>, entry: &AlternateEntry) -> Check {
    let Some(record) = record.filter(|r| r.is_live()) else {
        return Check::LeaveOut;
    };
    let KeyOutcome::Entry { hash, range } = target
        .recipe
        .compute(&record.fields, record.key.range.as_deref())
    else {
        return Check::LeaveOut;
    };
    let value = KeyValue::new(Some(hash), range);
    if value == entry.matched {
        return Check::Keep;
    }
    let row = rows::ak_key(target.schema, target.name, &value, &entry.primary).into_bytes();
    if row >= target.from && row < target.end {
        Check::Moved
    } else {
        Check::LeaveOut
    }
}
