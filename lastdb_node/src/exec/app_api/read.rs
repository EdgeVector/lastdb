//! `POST /app/v6/read`: a list of keyed reads, each with its own result or error.

use fold_db::access::AccessContext;
use fold_db::fold_db_core::query::RecordMetadata;
use fold_db::schema::types::field::HashRangeFilter;
use fold_db::schema::types::Query;
use futures::StreamExt as _;
use lastdb_api::{
    DatabaseName, FieldValues, FileInfo, InlineFileInfo, Key, Range, ReadItem, ReadKeyList,
    ReadKeysPage, ReadRecordsPage, ReadReply, ReadRequest, ReadResult, Record, SchemaName,
};
use serde::Deserialize;

use super::super::calling_app::active_app;
use super::{
    bad, database, error_envelope, fail, key_filter, ok, require_exact_name, require_read,
};
use crate::exec::query::{execute_query_with, QueryPage, QueryResponseFormat};
use crate::exec::reply::{map_host_err, HostError};
use crate::exec::schema_routes::resolve_schema_name;
use crate::exec::wire::{decode_cursor_token, encode_cursor_token, QueryRequest};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

mod marked_field;
mod points;

const MAX_READS: usize = lastdb_api::limits::READS_PER_REQUEST;
const KEY_LIST_DEFAULT: usize = lastdb_api::limits::READ_PAGE_DEFAULT;
const KEY_LIST_MAX: usize = lastdb_api::limits::READ_PAGE_CAP;
const CONCURRENT_READS: usize = 4;

/// The fields a read by key and a read by range share.
pub(super) struct Common<'a> {
    pub(super) database: Option<&'a DatabaseName>,
    pub(super) schema: &'a SchemaName,
    pub(super) via: Option<&'a str>,
    pub(super) limit: Option<usize>,
    pub(super) cursor: Option<&'a str>,
    pub(super) keys_only: bool,
    pub(super) file: bool,
    pub(super) file_dir: Option<&'a str>,
}

/// The shared fields of a read of records or keys. `None` for a key list.
pub(super) fn common(item: &ReadItem) -> Option<Common<'_>> {
    Some(match item {
        ReadItem::ByKey(read) => Common {
            database: read.database.as_ref(),
            schema: &read.schema,
            via: read.via.as_deref(),
            limit: read.limit,
            cursor: read.cursor.as_deref(),
            keys_only: read.keys_only.unwrap_or(false),
            file: read.file.unwrap_or(false),
            file_dir: read.file_dir.as_deref(),
        },
        ReadItem::ByRange(read) => Common {
            database: read.database.as_ref(),
            schema: &read.schema,
            via: read.via.as_deref(),
            limit: read.limit,
            cursor: read.cursor.as_deref(),
            keys_only: read.keys_only.unwrap_or(false),
            file: read.file.unwrap_or(false),
            file_dir: read.file_dir.as_deref(),
        },
        ReadItem::KeyList(_) => return None,
    })
}

pub(in crate::exec) async fn read_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let items = match parse(&req.body) {
        Ok(items) => items,
        Err(error) => return fail(&error),
    };
    let reply = execute_reads(host, items).await;
    UdsResponse::time_read_encoding(|| ok::<lastdb_api::route::ReadRoute>(reply))
}

#[cfg(feature = "direct-r2-dev")]
pub(in crate::exec) async fn restored(
    host: &Host,
    request: ReadRequest,
) -> Result<ReadReply, String> {
    if !(1..=MAX_READS).contains(&request.reads.len())
        || request.reads.iter().any(|item| match item {
            ReadItem::KeyList(keys) => keys.database.is_some(),
            _ => {
                common(item).is_none_or(|r| r.database.is_some() || r.file || r.file_dir.is_some())
            }
        })
    {
        return Err(
            "restored reads require a bounded default-database request without file export".into(),
        );
    }
    Ok(execute_reads(host, request.reads).await)
}

async fn execute_reads(host: &Host, items: Vec<ReadItem>) -> ReadReply {
    // Point reads share one lookup per schema. Every other read, and every
    // point read that path does not answer, runs on its own.
    let found = points::read(host, &items).await;
    let reads = items
        .into_iter()
        .zip(found)
        .map(|(item, found)| async move {
            match found {
                Some(point) => points::result(point),
                None => read_one(host, item)
                    .await
                    .unwrap_or_else(|error| ReadResult::Error(error_envelope(&error))),
            }
        });
    let results: Vec<ReadResult> = futures::stream::iter(reads)
        .buffered(CONCURRENT_READS)
        .collect()
        .await;
    ReadReply { results }
}

/// A read names a key, a range, or `keys_only` alone. Any other read does not parse
/// and refuses the request with HTTP 400.
fn parse(body: &[u8]) -> Result<Vec<ReadItem>, HostError> {
    let parsed: ReadRequest =
        serde_json::from_slice(body).map_err(|error| parse_error(body, &error))?;
    if parsed.reads.is_empty() {
        return Err(bad("reads must hold at least one read"));
    }
    if parsed.reads.len() > MAX_READS {
        return Err(bad(format!(
            "reads holds {} reads; the limit is {MAX_READS}",
            parsed.reads.len()
        )));
    }
    Ok(parsed.reads)
}

/// When the list parses, name the first read whose shape the contract rejects.
fn parse_error(body: &[u8], error: &serde_json::Error) -> HostError {
    #[derive(Deserialize)]
    struct Listed<'a> {
        #[serde(borrow)]
        reads: Vec<&'a serde_json::value::RawValue>,
    }
    let refused = serde_json::from_slice::<Listed<'_>>(body)
        .ok()
        .and_then(|listed| {
            listed.reads.iter().enumerate().find_map(|(index, raw)| {
                serde_json::from_str::<ReadItem>(raw.get())
                    .err()
                    .map(|error| (index, error))
            })
        });
    match refused {
        Some((index, error)) => super::refused_body(format!("read {index}: {error}")).at(index),
        None => super::refused_body(format!(
            "invalid {} body: {error}",
            <lastdb_api::route::ReadRoute as lastdb_api::Route>::PATH
        )),
    }
}

/// The filter of a primary-key read. The forms through a marked field are
/// served by `marked_field`.
fn filter(item: &ReadItem) -> Result<HashRangeFilter, HostError> {
    match item {
        ReadItem::ByKey(read) => key_filter(&read.key),
        ReadItem::ByRange(read) => match &read.range {
            Range::All(range) => Ok(HashRangeFilter::HashKey(range.hash.clone())),
            Range::Prefix(range) => Ok(HashRangeFilter::HashRangePrefix {
                hash: range.hash.clone(),
                prefix: range.prefix.clone(),
            }),
            Range::Bounds(range) => Ok(HashRangeFilter::HashRangeRange {
                hash: range.hash.clone(),
                start: range.start.clone(),
                end: range.end.clone(),
            }),
            Range::Sorted(_)
            | Range::FieldPrefix(_)
            | Range::FieldFrom(_)
            | Range::FieldUntil(_) => Err(bad(
                "range takes hash alone, hash with prefix, or hash with start and end, each as text",
            )),
        },
        ReadItem::KeyList(_) => Err(bad("a key list names no key and no range")),
    }
}

/// Every primary key of a schema, a page at a time. Only keys leave without a
/// key or a hash: a read of records still names one.
async fn list_keys(host: &Host, item: ReadKeyList) -> Result<ReadKeysPage, HostError> {
    let limit = match item.limit {
        Some(0) => return Err(bad("limit must be at least 1")),
        Some(limit) => limit.min(KEY_LIST_MAX),
        None => KEY_LIST_DEFAULT,
    };
    let schema = item.schema.0;
    let cursor = item.cursor;
    let database = item.database.map(|d| d.0);
    database::run_read(database.as_deref(), host, async {
        require_exact_name(host, &schema)?;
        let canonical = resolve_schema_name(host, &schema)?
            .ok_or_else(|| HostError::schema_absent(format!("no schema is named {schema}")))?;
        let report = host
            .records()?
            .list_schema_record_keys(&schema, &canonical, limit, cursor.as_deref(), None)
            .await
            .map_err(|error| map_host_err("key list failed", error))?;
        let keys = report
            .keys
            .iter()
            .map(|key| Key {
                hash: Some(key.hash.clone()),
                range: (!key.range.is_empty()).then(|| key.range.clone()),
            })
            .collect();
        Ok(ReadKeysPage {
            kind: lastdb_api::ResultKindKeys,
            keys,
            next_cursor: report.next_cursor,
        })
    })
    .await
}

async fn read_one(host: &Host, item: ReadItem) -> Result<ReadResult, HostError> {
    let read = match item {
        ReadItem::KeyList(list) => {
            require_read(&list.schema.0)?;
            return list_keys(host, list).await.map(ReadResult::Keys);
        }
        read => read,
    };
    let Some(shared) = common(&read) else {
        return Err(HostError::internal("read form is incomplete"));
    };
    require_read(&shared.schema.0)?;
    let owner_dir = file_dir(host, &shared)?;
    let cursor = decode_cursor_token(shared.cursor, "", "invalid cursor")?;
    let database = shared.database.map(|d| d.0.clone());
    database::run_read(
        database.as_deref(),
        host,
        read_in(host, &read, cursor, owner_dir),
    )
    .await
}

/// One read of records or keys, in the store of its database.
async fn read_in(
    host: &Host,
    item: &ReadItem,
    cursor: Option<fold_db::schema::types::QueryCursor>,
    owner_dir: Option<std::path::PathBuf>,
) -> Result<ReadResult, HostError> {
    let Some(shared) = common(item) else {
        return Err(HostError::internal("read form is incomplete"));
    };
    require_exact_name(host, &shared.schema.0)?;
    // A marked field takes typed values; the primary key takes text.
    let filter = match marked_field::filter(host, item)? {
        Some(filter) => filter,
        None => filter(item)?,
    };
    let schema = shared.schema.0.clone();
    let mut query = Query::new_with_filter(schema.clone(), Some(filter));
    query.key_name = shared.via.map(str::to_owned);
    // Only the full row form carries the file marker of a record. A key read
    // still reads and checks each record, but copies none of its fields.
    let response_format = if shared.keys_only {
        QueryResponseFormat::Keys
    } else {
        QueryResponseFormat::Full
    };
    let request = QueryRequest {
        query,
        limit: shared.limit,
        offset: None,
        cursor,
        response_format,
    };
    let (keys_only, with_paths) = (shared.keys_only, shared.file);
    let schema = schema.as_str();
    let dir = owner_dir.as_deref();
    execute_query_with(host, request, |page| async move {
        if keys_only {
            return keys_page(page).map(ReadResult::Keys);
        }
        let (mut records, metadata, next_cursor) = records_page(page)?;
        super::file_place::attach(host, schema, &mut records, &metadata, with_paths, dir).await?;
        Ok(ReadResult::Records(ReadRecordsPage {
            kind: lastdb_api::ResultKindRecords,
            records,
            next_cursor,
        }))
    })
    .await
}

/// `file_dir` is an owner-socket folder. An app's folder is its grant.
fn file_dir(host: &Host, read: &Common<'_>) -> Result<Option<std::path::PathBuf>, HostError> {
    let Some(dir) = read.file_dir else {
        return Ok(None);
    };
    if active_app().is_some() {
        return Err(bad(
            "file_dir is refused on the app socket; the app's folder is fixed by its grant",
        ));
    }
    if !read.file {
        return Err(bad("file_dir requires file"));
    }
    super::owner_file::accept(dir, &host.home).map(Some)
}

fn next_cursor(page: &QueryPage) -> Result<Option<String>, HostError> {
    encode_cursor_token(page.next_cursor.as_ref(), "", "cursor encoding failed")
}

fn key_of(key: fold_db::schema::types::KeyValue) -> Key {
    Key {
        hash: key.hash,
        range: key.range,
    }
}

fn keys_page(page: QueryPage) -> Result<ReadKeysPage, HostError> {
    Ok(ReadKeysPage {
        kind: lastdb_api::ResultKindKeys,
        next_cursor: next_cursor(&page)?,
        keys: page.rows.into_iter().map(|row| key_of(row.key)).collect(),
    })
}

/// The records of a page and each record's metadata, which `file_place` reads.
/// The fields move out of the page: they are the bulk of a reply.
/// The records of a page, each record's metadata, and the next cursor.
type RecordsPage = (Vec<Record>, Vec<Option<RecordMetadata>>, Option<String>);

fn records_page(page: QueryPage) -> Result<RecordsPage, HostError> {
    let next = next_cursor(&page)?;
    let mut records = Vec::with_capacity(page.rows.len());
    let mut metadata = Vec::with_capacity(page.rows.len());
    for row in page.rows {
        // An alternate entry whose record is gone has no revision and no fields.
        let found = row
            .record
            .unwrap_or_else(|| fold_db::fold_db_core::query::Record {
                revision: String::new(),
                created_by: None,
                updated_by: None,
                fields: std::collections::HashMap::default(),
                metadata: None,
            });
        let meta = found.metadata;
        let file = meta
            .as_ref()
            .and_then(|m| m.file.as_ref())
            .map(|marker| FileInfo {
                missing: marker.missing,
                name: marker.name.clone(),
                media_type: marker.media_type.clone(),
                size: marker.size_bytes,
                // `file_place` fills `local` when this device has the file.
                local: None,
                path: None,
            });
        let inline_file = meta
            .as_ref()
            .and_then(|m| m.inline_file.as_ref())
            .map(|marker| InlineFileInfo {
                name: marker.name.clone(),
                media_type: marker.media_type.clone(),
                size: marker.size_bytes,
                blob_id: marker.sha256.clone(),
                // `file_place` fills the bytes.
                data: String::new(),
            });
        records.push(Record {
            key: key_of(row.key),
            revision: found.revision,
            created_by: found.created_by,
            updated_by: found.updated_by,
            record: FieldValues(found.fields.into_iter().collect()),
            file,
            inline_file,
        });
        metadata.push(meta);
    }
    Ok((records, metadata, next))
}
