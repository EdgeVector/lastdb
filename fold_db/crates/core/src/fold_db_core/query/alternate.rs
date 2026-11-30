//! Named alternate-key count and paged query execution on [`QueryExecutor`].
//!
//! A named key is read only from the local sidecar. A schema may still carry
//! alternate addresses on each mutation; those values are not an index.

use super::{AlternateKeyPage, AlternatePage, QueryExecutor, Record};
use crate::alternate_keys::{self, AlternateEntry};
use crate::fold_db_core::alt_keys::CATCHING_UP;
use crate::schema::types::field::HashRangeFilter;
use crate::schema::types::operations::SortOrder;
use crate::schema::types::{KeyValue, Query, QueryCursor, Schema, SchemaError};
use lastdb_model::record_value::StoredRecord;
use schema_types::alternate_key_recipe::AlternateKeyRecipe;
use std::collections::HashMap;
use std::sync::Arc;

/// Read views one sidecar page or count tries. The sidecar is never older
/// than a read's view of the records, but it can be newer. A record that
/// moved inside the requested range after the view was taken has no entry
/// that matches the view, so the page or count is taken again in a new view,
/// and refused with `alternate key catching up` after the last try.
const READ_TRIES: usize = 3;

impl QueryExecutor {
    /// Count in a new read view each try (see [`READ_TRIES`]).
    pub async fn count_alternate_rows(&self, query: &Query) -> Result<usize, SchemaError> {
        for _ in 0..READ_TRIES {
            if let Some(count) = self.in_read_scope(self.count_alternate_once(query)).await? {
                return Ok(count);
            }
        }
        Err(SchemaError::Blocked(CATCHING_UP.into()))
    }

    /// One count in one read view. `None` when a record moved inside the
    /// requested range of a sidecar key during the count.
    async fn count_alternate_once(&self, query: &Query) -> Result<Option<usize>, SchemaError> {
        let (schema, name) = self.alternate_target(query).await?;
        let recipe = declared_recipe(&self.alt_keys, &schema.name, name)?;
        self.sidecar_count(&schema, name, &recipe, query).await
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
    async fn alternate_entries(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<CheckedEntries, SchemaError> {
        for _ in 0..READ_TRIES {
            let read = self.read_alternate_entries(query.clone(), limit, cursor.clone());
            if let Some(checked) = self.in_read_scope(read).await? {
                return Ok(checked);
            }
        }
        Err(SchemaError::Blocked(CATCHING_UP.into()))
    }

    /// One page of sidecar entries and their primary records. `None` when a
    /// record moved inside the requested range during the read.
    async fn read_alternate_entries(
        &self,
        mut query: Query,
        limit: usize,
        cursor: Option<QueryCursor>,
    ) -> Result<Option<CheckedEntries>, SchemaError> {
        let (schema, name) = self.alternate_target(&query).await?;
        let name = name.to_owned();
        let recipe = declared_recipe(&self.alt_keys, &schema.name, &name)?;
        self.sidecar_entries(&schema, &name, &recipe, query, limit, cursor)
            .await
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

fn declared_recipe(
    alt_keys: &crate::fold_db_core::alt_keys::AltKeys,
    schema: &str,
    name: &str,
) -> Result<AlternateKeyRecipe, SchemaError> {
    alt_keys
        .declared(schema, name)?
        .ok_or_else(|| alternate_keys::invalid("alternate key is not declared"))
}

pub(super) struct CheckedEntries {
    pub(super) entries: Vec<AlternateEntry>,
    pub(super) records: HashMap<KeyValue, Arc<StoredRecord>>,
    pub(super) has_more: bool,
    pub(super) comparison: String,
    pub(super) resume: Option<AlternateEntry>,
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
