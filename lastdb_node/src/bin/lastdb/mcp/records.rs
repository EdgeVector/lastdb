//! The MCP boundary accepts LastDB's typed batches. The owner socket supports
//! linking local files and exporting bytes, but these tools never take paths.

use super::{policy::Policy, Document};
use crate::uds_client::{describe, Client};
use lastdb_api::route::{ChangesRoute, ListSchemasRoute, ReadRoute, WriteRoute};
use lastdb_api::{
    ChangesRequest, DatabaseScopeQuery, ListSchemasQuery, ReadItem, ReadRequest, WriteItem,
    WriteRequest,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;

pub(super) fn tools() -> Result<Vec<Document>, String> {
    super::definitions(include_str!("records.json"))
}

pub(super) fn call(home: &Path, name: &str, args: &Document) -> Result<Document, String> {
    let client = Client::owner(home).for_mcp();
    match name {
        "schemas_list" => catalog(&client, parse(args)?),
        "schema_get" => {
            let SchemaLookup { schema, database } = parse(args)?;
            if schema.is_empty() {
                return Err("schema must be a nonempty name".into());
            }
            answer(client.get_schema(&schema, &DatabaseScopeQuery { database }))
        }
        "records_read" => read(&client, &parse(args)?),
        "records_write" => write(client, &parse(args)?),
        "records_changes" => {
            let changes: ChangesRequest = parse(args)?;
            if changes.refresh.is_some() {
                return Err("records_changes reads the local feed only. Omit refresh.".into());
            }
            let mut page = client
                .call::<ChangesRoute>(&changes)
                .map_err(|_| "Cannot read changes")?;
            let mut policy = Policy::new(&client);
            // Preserve through/head even for a page with only protected keys.
            page.changes
                .retain(|entry| policy.allows(changes.database.as_ref(), &entry.schema));
            serde_json::to_value(page).map_err(|_| "Cannot encode changes".into())
        }
        _ => Err(format!("Unknown record tool {name}")),
    }
}

fn parse<T: serde::de::DeserializeOwned>(args: &Document) -> Result<T, String> {
    T::deserialize(args).map_err(|_| "Invalid record arguments".into())
}

fn answer<T: Serialize>(reply: Result<T, lastdb_api::Error>) -> Result<Document, String> {
    let value = reply.map_err(|error| describe(&error))?;
    serde_json::to_value(value).map_err(|error| error.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaLookup {
    schema: String,
    database: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogOptions {
    database: Option<String>,
    include_full: Option<bool>,
    include_definition_ids: Option<bool>,
    include_definitions: Option<bool>,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct CatalogPage<'a> {
    count: usize,
    next_offset: Option<usize>,
    schemas: &'a [lastdb_api::SchemaListRow],
}

// The node supplies the whole catalog. Sort before paging so that the same
// catalog gives the same pages even if the node changes iteration order.
fn catalog(client: &Client, options: CatalogOptions) -> Result<Document, String> {
    let limit = options.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err("schemas_list limit must be between 1 and 100".into());
    }
    let query = ListSchemasQuery {
        database: options.database,
        include_full: options.include_full,
        include_definition_ids: options.include_definition_ids,
        include_definitions: options.include_definitions,
    };
    let mut list = client
        .call::<ListSchemasRoute>(&query)
        .map_err(|error| describe(&error))?;
    if list.next_cursor.is_some() {
        return Err("Server returned an incomplete schema catalog".into());
    }
    list.schemas.sort_by(|a, b| a.name.cmp(&b.name));
    let count = list.schemas.len();
    let start = options.offset.unwrap_or(0).min(count);
    let end = (start + limit).min(count);
    serde_json::to_value(CatalogPage {
        count,
        next_offset: (end < count).then_some(end),
        schemas: &list.schemas[start..end],
    })
    .map_err(|error| error.to_string())
}

fn read(client: &Client, request: &ReadRequest) -> Result<Document, String> {
    if request.reads.len() > 64 {
        return Err("Too many reads".into());
    }
    let mut policy = Policy::new(client);
    for item in &request.reads {
        let (db, schema) = match item {
            ReadItem::ByKey(r) => (&r.database, &r.schema),
            ReadItem::ByRange(r) => (&r.database, &r.schema),
            ReadItem::KeyList(r) => (&r.database, &r.schema),
        };
        policy.require(db.as_ref(), &schema.0)?;
        let export = match item {
            ReadItem::ByKey(key) => key.file.is_some() || key.file_dir.is_some(),
            ReadItem::ByRange(range) => range.file.is_some() || range.file_dir.is_some(),
            ReadItem::KeyList(_) => false,
        };
        if export {
            return Err("records_read does not export files. Omit file and file_dir.".into());
        }
    }
    answer(client.call::<ReadRoute>(request))
}

fn write(client: Client, request: &WriteRequest) -> Result<Document, String> {
    let mut policy = Policy::new(&client);
    for mutation in &request.mutations {
        let schema = match mutation {
            WriteItem::Create(w) => &w.schema,
            WriteItem::Replace(w) => &w.schema,
            WriteItem::Delete(w) => &w.schema,
        };
        policy.require(request.database.as_ref(), &schema.0)?;
        let attachment = match mutation {
            WriteItem::Create(create) => create.file.is_some() || create.inline_file.is_some(),
            WriteItem::Replace(replace) => {
                !replace.file.is_absent() || !replace.inline_file.is_absent()
            }
            WriteItem::Delete(_) => false,
        };
        if attachment {
            return Err("records_write does not accept file or inline_file fields".into());
        }
    }
    // As in the CLI write command, leave the daemon time to finish its flush.
    let timeout =
        lastdb_node::lastdb_uds::handler_timeout().saturating_add(Duration::from_secs(20));
    answer(client.timeout(timeout).call::<WriteRoute>(request))
}
