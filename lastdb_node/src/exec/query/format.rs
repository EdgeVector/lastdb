//! Typed query pages and ascending range sorting.

use std::cmp::Ordering;

use fold_db::alternate_keys::AlternateEntry;
use fold_db::fold_db_core::query::{AlternateKeyPage, AlternatePage, Record};
use fold_db::schema::types::key_comparison::RangeKeyComparison;
use fold_db::schema::types::{KeyValue, QueryCursor, SchemaError};

use crate::exec::reply::HostError;

/// One row of a query page.
pub(in crate::exec) struct QueryRow {
    pub(in crate::exec) key: KeyValue,
    /// `None` in a key page, and for an alternate entry whose record is gone.
    pub(in crate::exec) record: Option<Record>,
}

/// One page of a query and the cursor of the next page.
pub(in crate::exec) struct QueryPage {
    pub(in crate::exec) rows: Vec<QueryRow>,
    pub(in crate::exec) next_cursor: Option<QueryCursor>,
}

/// The page of the first `limit` rows. `rows` holds one more row than the
/// page when there is a next page.
pub(super) fn cursor_page(
    mut rows: Vec<QueryRow>,
    limit: usize,
    resume: Option<KeyValue>,
    comparison: Option<String>,
) -> QueryPage {
    let has_more = rows.len() > limit || resume.is_some();
    rows.truncate(limit);
    let next_cursor = resume
        .or_else(|| {
            has_more
                .then(|| rows.last().map(|row| row.key.clone()))
                .flatten()
        })
        .map(|key| QueryCursor::new(key, comparison));
    QueryPage { rows, next_cursor }
}

pub(super) fn record_rows(records: impl IntoIterator<Item = (KeyValue, Record)>) -> Vec<QueryRow> {
    records
        .into_iter()
        .map(|(key, record)| QueryRow {
            key,
            record: Some(record),
        })
        .collect()
}

/// Rows that hold only their key.
pub(super) fn key_rows(keys: Vec<KeyValue>) -> Vec<QueryRow> {
    keys.into_iter()
        .map(|key| QueryRow { key, record: None })
        .collect()
}

pub(super) fn alternate_page(mut page: AlternatePage) -> QueryPage {
    let rows = page
        .entries
        .iter()
        .map(|entry| QueryRow {
            key: entry.primary.clone(),
            record: page.values.remove(&entry.primary),
        })
        .collect();
    QueryPage {
        rows,
        next_cursor: alternate_cursor(page.resume, page.has_more, page.comparison),
    }
}

/// The rows of `alternate_page`, holding only the primary key.
pub(super) fn alternate_keys(page: AlternateKeyPage) -> QueryPage {
    let rows = page
        .entries
        .into_iter()
        .map(|entry| QueryRow {
            key: entry.primary,
            record: None,
        })
        .collect();
    QueryPage {
        rows,
        next_cursor: alternate_cursor(page.resume, page.has_more, page.comparison),
    }
}

/// The cursor after `resume`, the entry the next page starts after.
fn alternate_cursor(
    resume: Option<AlternateEntry>,
    has_more: bool,
    comparison: String,
) -> Option<QueryCursor> {
    resume.filter(|_| has_more).map(|e| {
        let mut c = QueryCursor::new(e.matched, Some(comparison));
        c.alternate_primary = Some(e.primary);
        c
    })
}

pub(super) fn sort_rows(
    rows: &mut [QueryRow],
    range_cmp: Option<&RangeKeyComparison>,
) -> Result<(), HostError> {
    fn range(row: &QueryRow) -> &str {
        row.key.range.as_deref().unwrap_or("")
    }
    fn hash(row: &QueryRow) -> &str {
        row.key.hash.as_deref().unwrap_or("")
    }
    if let Some(cmp) = range_cmp {
        for row in &*rows {
            cmp.validate_value(range(row))
                .map_err(SchemaError::InvalidData)?;
        }
    }
    let mut err = None;
    rows.sort_by(|a, b| {
        let ord = if let Some(cmp) = range_cmp {
            match cmp.compare(range(a), range(b)) {
                Ok(o) => o,
                Err(d) => {
                    err.get_or_insert(SchemaError::InvalidData(d));
                    return Ordering::Equal;
                }
            }
        } else {
            range(a).cmp(range(b))
        };
        ord.then_with(|| hash(a).cmp(hash(b)))
    });
    err.map_or(Ok(()), |e| Err(e.into()))
}
