//! Alternate-key count and paged query execution on [`QueryExecutor`].

use super::fill_wait::{is_stale_alternate_view_error, FILLING, FILL_WAIT};
use super::{AlternateKeyPage, AlternatePage, QueryExecutor, Record};
use crate::alternate_keys::{self, AlternateEntry};
use crate::schema::types::field::HashRangeFilter;
use crate::schema::types::operations::SortOrder;
use crate::schema::types::{KeyValue, Query, QueryCursor, Schema, SchemaError};
use crate::storage::disk_pack::PackReadScope;
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_value::StoredRecord;
use schema_types::typed_key::ComputedKey;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

/// Read views one page or count tries. A try whose view was taken while a
/// fill of an alternate key began or ended is taken again (`fill_wait`), and
/// refused with `alternate key filling` after the last try.
const READ_TRIES: usize = 3;

impl QueryExecutor {
    /// Count in a new read view each try (see [`READ_TRIES`]).
    /// When an outer read scope is already active, runs once in that scope so
    /// the outer caller can observe any epoch change and open a fresh view.
    pub async fn count_alternate_rows(&self, query: &Query) -> Result<usize, SchemaError> {
        if PackReadScope::is_active(&self.db_ops.native_runtime()) {
            return self.count_alternate_once(query).await;
        }
        let deadline = Instant::now() + FILL_WAIT;
        for _ in 0..READ_TRIES {
            let epoch = self.await_key_fill_until(query, deadline).await?;
            let count = match self.in_read_scope(self.count_alternate_once(query)).await {
                Ok(count) => count,
                Err(err)
                    if self.fill_epoch() != epoch
                        && is_stale_alternate_view_error(&err.to_string()) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            };
            if self.fill_epoch() == epoch {
                return Ok(count);
            }
        }
        Err(SchemaError::Blocked(FILLING.into()))
    }

    /// One count in one read view.
    async fn count_alternate_once(&self, query: &Query) -> Result<usize, SchemaError> {
        let (schema, name) = self.alternate_target(query).await?;
        computed_key(&schema, name)?;
        let filter = query
            .filter
            .as_ref()
            .ok_or_else(|| alternate_keys::invalid("alternate count requires a key"))?;
        let store = self.db_ops.records();
        let (mut after, mut count) = (None, 0usize);
        loop {
            let entries = store
                .select_alternate_entries(&schema, name, filter, after.as_ref(), 128)
                .await?;
            let addrs = entries
                .iter()
                .map(|e| store.record_key(&schema, &e.primary))
                .collect::<Result<Vec<_>, _>>()?;
            for (e, r) in entries.iter().zip(store.read_records(&addrs).await?) {
                if !r.is_some_and(|r| {
                    r.is_live() && r.alternate_address(&schema, name).as_ref() == Some(&e.matched)
                }) {
                    return Err(alternate_keys::invalid(
                        "alternate count found an entry without its current primary record",
                    ));
                }
            }
            count = count
                .checked_add(entries.len())
                .ok_or_else(|| alternate_keys::invalid("alternate count overflow"))?;
            if entries.len() < 128 {
                return Ok(count);
            }
            after = entries.last().cloned();
        }
    }

    pub async fn query_alternate_page(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<AlternatePage, SchemaError> {
        let checked = self.alternate_entries(query, limit, cursor).await?;
        Ok(AlternatePage {
            values: checked
                .records
                .into_iter()
                .map(|(k, r)| (k, Record::from_stored(&r)))
                .collect(),
            entries: checked.entries,
            has_more: checked.has_more,
            comparison: checked.comparison,
            resume: checked.resume,
        })
    }

    /// The same page as `query_alternate_page`, with the same checks of each
    /// entry against its primary record, without a copy of the records.
    pub async fn query_alternate_key_page(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<AlternateKeyPage, SchemaError> {
        let checked = self.alternate_entries(query, limit, cursor).await?;
        Ok(AlternateKeyPage {
            entries: checked.entries,
            has_more: checked.has_more,
            comparison: checked.comparison,
            resume: checked.resume,
        })
    }

    /// One page, taken in a new read view each try (see [`READ_TRIES`]).
    /// When an outer read scope is already active (such as `execute_in_view`),
    /// reads once without looping on the pinned view so the outer scope can
    /// detect an epoch change and capture a fresh view.
    async fn alternate_entries(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<CheckedEntries, SchemaError> {
        if PackReadScope::is_active(&self.db_ops.native_runtime()) {
            return self.read_alternate_entries(query, limit, cursor).await;
        }
        let deadline = Instant::now() + FILL_WAIT;
        for _ in 0..READ_TRIES {
            let epoch = self.await_key_fill_until(&query, deadline).await?;
            let read = self.read_alternate_entries(query.clone(), limit, cursor.clone());
            let checked = match self.in_read_scope(read).await {
                Ok(checked) => checked,
                Err(err)
                    if self.fill_epoch() != epoch
                        && is_stale_alternate_view_error(&err.to_string()) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            };
            if self.fill_epoch() == epoch {
                return Ok(checked);
            }
        }
        Err(SchemaError::Blocked(FILLING.into()))
    }

    /// One page of alternate entries and their primary records. Each entry must
    /// name a live primary record whose computed alternate address is the entry.
    async fn read_alternate_entries(
        &self,
        mut query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<CheckedEntries, SchemaError> {
        let (schema, name) = self.alternate_target(&query).await?;
        let name = name.to_owned();
        let key = computed_key(&schema, &name)?;
        query.key_name = None;
        let filter = query
            .filter
            .take()
            .ok_or_else(|| alternate_keys::invalid("alternate filter is absent"))?;
        let spec = (&schema.name, key, &name, &filter);
        let spec_bytes = serde_json::to_vec(&spec)
            .map_err(|_| alternate_keys::invalid("invalid alternate comparison"))?;
        let comparison = format!(
            "{}{}",
            disk_format::crypto::ALTERNATE_CURSOR_PREFIX,
            sha256_hex(spec_bytes)
        );
        let after = parse_alternate_cursor(cursor, &comparison)?;
        let mut entries = self
            .db_ops
            .records()
            .select_alternate_entries(
                &schema,
                &name,
                &filter,
                after.as_ref(),
                limit.saturating_add(1),
            )
            .await?;
        let has_more = entries.len() > limit;
        entries.truncate(limit);
        let records = self.primary_records(query, &entries).await?;
        check_entries(&schema, &entries, &records, &name)?;
        let resume = entries.last().cloned();
        Ok(CheckedEntries {
            entries,
            records,
            has_more,
            comparison,
            resume,
        })
    }

    pub(super) async fn primary_records(
        &self,
        mut query: Query,
        entries: &[AlternateEntry],
    ) -> Result<HashMap<KeyValue, Arc<StoredRecord>>, SchemaError> {
        if entries.is_empty() {
            return Ok(HashMap::new());
        }
        query.filter = Some(HashRangeFilter::HashRangeKeys(
            entries
                .iter()
                .map(|e| {
                    (
                        e.primary.hash.clone().unwrap_or_default(),
                        e.primary.range.clone().unwrap_or_default(),
                    )
                })
                .collect(),
        ));
        Ok(self
            .query_current_stored(query, None)
            .await?
            .into_iter()
            .collect())
    }

    /// The schema and key name of an alternate query, with its controls checked.
    async fn alternate_target<'a>(
        &self,
        query: &'a Query,
    ) -> Result<(Schema, &'a str), SchemaError> {
        let schema = self
            .prepare_query_schema(query)
            .await?
            .ok_or_else(|| alternate_keys::invalid("alternate schema is absent"))?;
        if query
            .sort_order
            .as_ref()
            .is_some_and(|o| *o != SortOrder::Asc)
            || query.expected_total_count.is_some()
        {
            return Err(alternate_keys::invalid(
                "unsupported alternate query controls",
            ));
        }
        let name = query
            .key_name
            .as_deref()
            .ok_or_else(|| alternate_keys::invalid("alternate name is absent"))?;
        Ok((schema, name))
    }
}

fn computed_key<'a>(schema: &'a Schema, name: &str) -> Result<&'a ComputedKey, SchemaError> {
    schema
        .require_record_keys()?
        .alternates
        .get(name)
        .and_then(|key| key.fields.as_ref())
        .ok_or_else(|| alternate_keys::invalid("alternate key is not declared"))
}

pub(super) struct CheckedEntries {
    pub(super) entries: Vec<AlternateEntry>,
    pub(super) records: HashMap<KeyValue, Arc<StoredRecord>>,
    pub(super) has_more: bool,
    pub(super) comparison: String,
    pub(super) resume: Option<AlternateEntry>,
}

/// An alternate entry is a link; the primary record is the truth.
fn check_entries(
    schema: &Schema,
    entries: &[AlternateEntry],
    records: &HashMap<KeyValue, Arc<StoredRecord>>,
    name: &str,
) -> Result<(), SchemaError> {
    for e in entries {
        let rec = records.get(&e.primary).ok_or_else(|| {
            SchemaError::InvalidData(format!(
                "alternate page is missing a primary record ({} entries, {} records)",
                entries.len(),
                records.len()
            ))
        })?;
        if rec.alternate_address(schema, name).as_ref() != Some(&e.matched) {
            return Err(alternate_keys::invalid(
                "alternate entry does not match its primary record",
            ));
        }
    }
    Ok(())
}

pub(super) fn parse_alternate_cursor(
    cursor: Option<QueryCursor>,
    comparison: &str,
) -> Result<Option<AlternateEntry>, SchemaError> {
    let Some(c) = cursor else {
        return Ok(None);
    };
    if c.comparison.as_deref() != Some(comparison) {
        return Err(alternate_keys::invalid(
            "alternate cursor does not match this query",
        ));
    }
    let primary = c.alternate_primary.clone().ok_or_else(|| {
        alternate_keys::invalid("alternate cursor requires its primary tie-breaker")
    })?;
    Ok(Some(AlternateEntry {
        primary,
        matched: c.into_key(),
    }))
}
