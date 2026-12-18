//! The point reads of one `/app/v6/read` request.
//!
//! The point reads of one schema share one schema lookup and one storage read.

use fold_db::fold_db_core::query::PointRecord;
use lastdb_api::{FieldValues, Key, ReadItem, ReadRecordsPage, ReadResult, Record};

use super::{database, key_filter, require_exact_name, require_read};
use crate::exec::schema_routes::resolve_schema_name;
use crate::host::Host;

/// The point reads among `items`, answered in one read per schema and database.
/// `None` where an item is not a point read, or where this path cannot answer it;
/// the per-read path then reads that item and gives any error.
pub(super) async fn read(host: &Host, items: &[ReadItem]) -> Vec<Option<PointRecord>> {
    let mut found = vec![None; items.len()];
    for (database, schema, group) in groups(items) {
        let Some(answers) = read_group(host, database, schema, items, &group).await else {
            continue;
        };
        for (at, answer) in group.into_iter().zip(answers) {
            // A record with a file or inline file goes through `file_place`, on the per-read path.
            found[at] = answer.filter(|(_, record)| {
                record
                    .as_ref()
                    .is_none_or(|record| record.file.is_none() && record.inline_file.is_none())
            });
        }
    }
    found
}

/// A plain read of one key: no paging, no alternate key, no file request.
fn is_point(item: &ReadItem) -> bool {
    let ReadItem::ByKey(read) = item else {
        return false;
    };
    !read.key.hash.is_empty()
        && read.via.is_none()
        && read.limit.is_none()
        && read.cursor.is_none()
        && !read.keys_only.unwrap_or(false)
        && !read.file.unwrap_or(false)
        && read.file_dir.is_none()
        && require_read(&read.schema.0).is_ok()
}

/// The point reads grouped by database and schema, in request order.
fn groups(items: &[ReadItem]) -> Vec<(Option<&str>, &str, Vec<usize>)> {
    let mut groups: Vec<(Option<&str>, &str, Vec<usize>)> = Vec::new();
    for (at, item) in items.iter().enumerate().filter(|(_, item)| is_point(item)) {
        let ReadItem::ByKey(read) = item else {
            continue;
        };
        let place = (
            read.database.as_ref().map(|d| d.0.as_str()),
            read.schema.0.as_str(),
        );
        match groups.iter_mut().find(|(d, s, _)| (*d, *s) == place) {
            Some((_, _, group)) => group.push(at),
            None => groups.push((place.0, place.1, vec![at])),
        }
    }
    groups
}

async fn read_group(
    host: &Host,
    database: Option<&str>,
    schema: &str,
    items: &[ReadItem],
    group: &[usize],
) -> Option<Vec<Option<PointRecord>>> {
    let filters = group
        .iter()
        .map(|&at| match &items[at] {
            ReadItem::ByKey(read) => key_filter(&read.key).ok(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let answers = database::run_read(database, host, async {
        require_exact_name(host, schema)?;
        let Some(canonical) = resolve_schema_name(host, schema)? else {
            return Ok(None);
        };
        let records = host.records()?;
        let points = records
            .query_executor()
            .point_records(&canonical, filters)
            .await?;
        Ok(Some(points))
    })
    .await;
    answers.ok().flatten()
}

/// The result of one point read: the record, or no record. A point read has no next page.
/// `read` answers only a record without a file or inline file; `file_place` handles the others.
pub(super) fn result((key, record): PointRecord) -> ReadResult {
    let records = record
        .map(|record| Record {
            key: Key {
                hash: key.hash.clone(),
                range: key.range.clone(),
            },
            revision: fold_db::record_value::stamp_revision(&record.stamp),
            created_by: record.created_by.clone(),
            updated_by: record.updated_by.clone(),
            record: FieldValues(
                record
                    .fields
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
            ),
            file: None,
            inline_file: None,
        })
        .into_iter()
        .collect();
    ReadResult::Records(ReadRecordsPage {
        kind: lastdb_api::ResultKindRecords,
        records,
        next_cursor: None,
    })
}
