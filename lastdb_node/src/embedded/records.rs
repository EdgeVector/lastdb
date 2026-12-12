//! App-namespace records on the open store.
//!
//! One namespace is the schema `{namespace}/Item`: a hash key and a `body`
//! string. `list` returns those primary keys. It is the key list of that
//! schema, not a field filter.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::record_value::stamp_revision;
use fold_db::schema::types::field::HashRangeFilter;
use fold_db::schema::types::{CasExpectation, KeyValue, Mutation, MutationType, Schema};
use lastdb_api::{
    AppDeclareSchemaRequest, DatabasesSchema, DeclaredSchemaType, FieldValues,
    SchemaFieldValueType, SchemaRecordKeyDefinition, SchemaRecordKeyKind, SchemaRecordKeys,
};
use serde_json::Value;

use crate::host::Host;

const LIST_CAP: usize = 4096;
const PAGE: usize = 256;

pub(super) fn put(
    rt: &tokio::runtime::Runtime,
    host: &Arc<Host>,
    namespace: &str,
    key: &str,
    body: &str,
) -> Result<(), String> {
    let key = require_key(key)?;
    rt.block_on(write(host, namespace, key, body))
}

pub(super) fn get(
    rt: &tokio::runtime::Runtime,
    host: &Arc<Host>,
    namespace: &str,
    key: &str,
) -> Result<Option<String>, String> {
    let key = require_key(key)?;
    rt.block_on(async {
        let store = store(host)?;
        let name = ensure_schema(&store, namespace).await?;
        Ok(read_live(&store, &name, key).await?.map(|found| found.body))
    })
}

pub(super) fn list(
    rt: &tokio::runtime::Runtime,
    host: &Arc<Host>,
    namespace: &str,
) -> Result<Vec<String>, String> {
    rt.block_on(async {
        let store = store(host)?;
        let name = ensure_schema(&store, namespace).await?;
        list_keys(&store, &name).await
    })
}

struct Live {
    revision: String,
    body: String,
}

async fn write(host: &Arc<Host>, namespace: &str, key: &str, body: &str) -> Result<(), String> {
    let store = store(host)?;
    let name = ensure_schema(&store, namespace).await?;
    let existing = read_live(&store, &name, key).await?;
    let (kind, expected) = match existing {
        Some(live) => (
            MutationType::Replace,
            CasExpectation::Revision {
                revision: live.revision,
            },
        ),
        None => (MutationType::Create, CasExpectation::Absent),
    };
    let mut fields = FieldValues::default();
    fields
        .0
        .insert("id".to_owned(), Value::String(key.to_owned()));
    fields
        .0
        .insert("body".to_owned(), Value::String(body.to_owned()));
    let mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        RecordTarget {
            schema: name,
            key: KeyValue::new(Some(key.to_owned()), None),
        },
        fields.0.into_iter().collect::<HashMap<_, _>>(),
        kind,
        expected,
    );
    store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

async fn read_live(store: &FoldDB, schema: &str, key: &str) -> Result<Option<Live>, String> {
    let found = store
        .query_executor()
        .point_records(schema, vec![HashRangeFilter::HashKey(key.to_owned())])
        .await
        .map_err(|error| error.to_string())?;
    let Some(Some((_, record))) = found.into_iter().next() else {
        return Err(format!("the key could not be read in {schema}"));
    };
    let Some(record) = record.filter(|record| !record.deleted) else {
        return Ok(None);
    };
    let body = record
        .fields
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(Some(Live {
        revision: stamp_revision(&record.stamp),
        body,
    }))
}

async fn list_keys(store: &FoldDB, schema: &str) -> Result<Vec<String>, String> {
    let mut keys = Vec::new();
    let mut cursor = None;
    loop {
        let report = store
            .list_schema_record_keys(schema, schema, PAGE, cursor.as_deref(), None)
            .await
            .map_err(|error| error.to_string())?;
        for key in report.keys {
            if keys.len() == LIST_CAP {
                return Err(format!(
                    "{schema} holds more than {LIST_CAP} keys; read it by key"
                ));
            }
            keys.push(shown_key(&key.hash, &key.range));
        }
        if !report.has_more {
            return Ok(keys);
        }
        cursor = report.next_cursor;
        if cursor.is_none() {
            return Ok(keys);
        }
    }
}

fn shown_key(hash: &str, range: &str) -> String {
    if range.is_empty() {
        hash.to_owned()
    } else {
        format!("{hash}/{range}")
    }
}

async fn ensure_schema(store: &FoldDB, namespace: &str) -> Result<String, String> {
    let name = schema_name(namespace)?;
    if store
        .schema_manager()
        .resolve_schema(&name)
        .await
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Ok(name);
    }
    let request = declare_request(&name, namespace);
    let schema = prepared(request.schema, namespace, &name)?;
    store
        .schema_manager()
        .load_schema_internal(schema)
        .await
        .map_err(|error| error.to_string())?;
    Ok(name)
}

fn schema_name(namespace: &str) -> Result<String, String> {
    let ok = !namespace.is_empty()
        && namespace.len() <= 64
        && namespace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if ok {
        Ok(format!("{namespace}/Item"))
    } else {
        Err("an app namespace is one segment of letters, digits, '_' or '-'".into())
    }
}

fn declare_request(name: &str, namespace: &str) -> AppDeclareSchemaRequest {
    AppDeclareSchemaRequest {
        app_id: namespace.to_owned(),
        schema: item_schema(name, namespace),
        intent: None,
        retention: None,
    }
}

fn item_schema(name: &str, namespace: &str) -> DatabasesSchema {
    DatabasesSchema {
        name: name.to_owned(),
        descriptive_name: None,
        purpose_statement: None,
        schema_type: Some(DeclaredSchemaType::Hash),
        record_keys: SchemaRecordKeys {
            primary: SchemaRecordKeyDefinition {
                kind: SchemaRecordKeyKind::Hash,
                allow_absent: None,
                range_type: None,
            },
        },
        file_required: false,
        fields: vec!["id".into(), "body".into()],
        field_classifications: BTreeMap::new(),
        field_descriptions: BTreeMap::from([
            ("id".into(), "record id".into()),
            ("body".into(), "record body".into()),
        ]),
        field_interest_categories: BTreeMap::new(),
        field_types: BTreeMap::from([
            ("id".into(), SchemaFieldValueType::String),
            ("body".into(), SchemaFieldValueType::String),
        ]),
        field_keys: BTreeMap::new(),
        field_hashes: BTreeMap::new(),
        field_versions: BTreeMap::from([("id".into(), 1), ("body".into(), 1)]),
        field_declarations: BTreeMap::new(),
        identity_hash: None,
        identity_hash_algo_version: None,
        owner_app_id: Some(namespace.to_owned()),
    }
}

fn prepared(declared: DatabasesSchema, app_id: &str, name: &str) -> Result<Schema, String> {
    let wire = schema_types::DeclarativeSchemaDefinition::from_declared(declared)
        .map_err(|error| format!("{name}: {error}"))?;
    let mut schema = Schema::from(wire);
    schema
        .normalize_owned_declaration("app_id", app_id)
        .map_err(|error| format!("{name}: {error}"))?;
    Ok(schema)
}

fn require_key(key: &str) -> Result<&str, String> {
    if key.is_empty() || key.len() > 512 || key.chars().any(char::is_control) {
        return Err("a record key is nonempty text without control characters".into());
    }
    Ok(key)
}

fn store(host: &Host) -> Result<Arc<FoldDB>, String> {
    host.records().map_err(|error| error.to_string())
}
