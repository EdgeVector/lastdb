//! Records, databases, sync and the node's identity.

use lastdb_ffi::{DatabaseInfo, Node, RecordWrite};
use serde_json::{json, Value};

use crate::request::{done, failed, value, Answer, Request};

pub(crate) fn run(node: &Node, op: &str, req: &Request) -> Answer {
    Some(match op {
        "sync" => done(node.sync_tick()),
        "sync_changed" => value(node.sync_changed()),
        "catch_up" => done(node.catch_up_in_process()),
        "recovery_phrase" => value(node.recovery_phrase()),
        "confirm_recovery_phrase" => done(node.confirm_recovery_phrase()),
        "node_key" => value(node.node_key()),
        "device_id" => value(node.device_id()),
        "spool_pending" => value(node.spool_pending()),
        "databases" => node
            .list_databases()
            .map(|rows| Value::Array(rows.into_iter().map(database).collect()))
            .map_err(failed),
        _ => return keyed(node, op, req),
    })
}

/// The ops that name a key or a database.
fn keyed(node: &Node, op: &str, req: &Request) -> Answer {
    Some(match op {
        "put" => put(node, req),
        "get" => get(node, req),
        "list" => req.text("ns").and_then(|ns| value(node.list(&ns))),
        "create_database" => create_database(node, req),
        "put_record" => put_record(node, req),
        "get_record" => get_record(node, req),
        "delete_record" => delete_record(node, req),
        "list_records" => list_records(node, req),
        _ => return None,
    })
}

fn database(info: DatabaseInfo) -> Value {
    json!({ "id": info.id, "name": info.name })
}

fn put(node: &Node, req: &Request) -> Result<Value, String> {
    done(node.put(&req.text("ns")?, &req.text("key")?, &req.text("body")?))
}

fn get(node: &Node, req: &Request) -> Result<Value, String> {
    let found = node
        .get(&req.text("ns")?, &req.text("key")?)
        .map_err(failed)?;
    Ok(json!(found))
}

fn create_database(node: &Node, req: &Request) -> Result<Value, String> {
    node.create_database(&req.text("name")?, req.json_text("setup").as_bytes())
        .map(database)
        .map_err(failed)
}

fn put_record(node: &Node, req: &Request) -> Result<Value, String> {
    value(node.put_record(RecordWrite {
        database: req.text("database")?,
        schema: req.text("schema")?,
        hash: req.text("hash")?,
        range: req.optional("range"),
        record_json: req.json_text("record"),
        file: None,
        inline_file: None,
    }))
}

fn get_record(node: &Node, req: &Request) -> Result<Value, String> {
    let found = node
        .get_record(
            &req.text("database")?,
            &req.text("schema")?,
            &req.text("hash")?,
            req.optional("range"),
        )
        .map_err(failed)?;
    Ok(found.map_or(Value::Null, |record| {
        let fields: Value = serde_json::from_str(&record.record_json).unwrap_or(Value::Null);
        json!({ "revision": record.revision, "record": fields })
    }))
}

fn delete_record(node: &Node, req: &Request) -> Result<Value, String> {
    value(node.delete_record(
        &req.text("database")?,
        &req.text("schema")?,
        &req.text("hash")?,
        req.optional("range"),
    ))
}

fn list_records(node: &Node, req: &Request) -> Result<Value, String> {
    let keys = node
        .list_records(&req.text("database")?, &req.text("schema")?)
        .map_err(failed)?;
    Ok(keys
        .into_iter()
        .map(|key| json!({ "hash": key.hash, "range": key.range }))
        .collect())
}
