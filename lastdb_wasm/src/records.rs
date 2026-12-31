//! Records, databases, sync and the node's identity.

use lastdb_ffi::{
    DatabaseInfo, DeleteResult, Node, RecordWrite, SyncOutcome, WriteResult, WriteState,
};
use serde_json::{json, Value};

use crate::request::{done, failed, value, Answer, Request};

pub(crate) fn run(node: &Node, op: &str, req: &Request) -> Answer {
    Some(match op {
        "sync" => sync(node, req),
        "changes" => changes(node, req),
        "write_status" => write_status(node, req),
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

/// The budget of a sync that names none, as in the Swift SDK.
const SYNC_BUDGET_MS: u64 = 5000;

/// `{"databases": [{"id", "outcome", "reason", "unsent", "more"}], "next_in_ms"}`.
fn sync(node: &Node, req: &Request) -> Result<Value, String> {
    let budget = req.number_or("budget_ms", SYNC_BUDGET_MS);
    let report = node.sync(budget).map_err(failed)?;
    let databases: Vec<Value> = report
        .databases
        .into_iter()
        .map(|one| {
            json!({
                "id": one.id,
                "outcome": outcome(one.outcome),
                "reason": one.reason,
                "unsent": one.unsent,
                "more": one.more,
            })
        })
        .collect();
    Ok(json!({ "databases": databases, "next_in_ms": report.next_in_ms }))
}

fn outcome(outcome: SyncOutcome) -> &'static str {
    match outcome {
        SyncOutcome::Ok => "ok",
        SyncOutcome::Offline => "offline",
        SyncOutcome::NoAccess => "no_access",
        SyncOutcome::PaymentRequired => "payment_required",
        SyncOutcome::LinkOutdated => "link_outdated",
        SyncOutcome::Failed => "failed",
    }
}

/// `{"id", "head", "through", "gap", "changes": [{"seq", "schema", "hash", "range", "deleted"}]}`.
fn changes(node: &Node, req: &Request) -> Result<Value, String> {
    let page = node
        .changes(&req.text("database")?, req.number_or_zero("after"))
        .map_err(failed)?;
    let changes: Vec<Value> = page
        .changes
        .into_iter()
        .map(|one| {
            json!({
                "seq": one.seq,
                "schema": one.schema,
                "hash": one.hash,
                "range": one.range,
                "deleted": one.deleted,
            })
        })
        .collect();
    Ok(json!({
        "id": page.id,
        "head": page.head,
        "through": page.through,
        "gap": page.gap,
        "changes": changes,
    }))
}

/// `pending`, `published`, `not_accepted` or `unknown`.
fn write_status(node: &Node, req: &Request) -> Result<Value, String> {
    let state = node
        .write_status(&req.text("database")?, &req.text("mutation_id")?)
        .map_err(failed)?;
    Ok(json!(match state {
        WriteState::Pending => "pending",
        WriteState::Published => "published",
        WriteState::NotAccepted => "not_accepted",
        WriteState::Unknown => "unknown",
    }))
}

/// `{"status": "applied", "revision"}` or `{"status": "pending", "mutation_id"}`.
fn put_record(node: &Node, req: &Request) -> Result<Value, String> {
    let written = node.put_record(RecordWrite {
        database: req.text("database")?,
        schema: req.text("schema")?,
        hash: req.text("hash")?,
        range: req.optional("range"),
        record_json: req.json_text("record"),
        file: None,
        inline_file: None,
    });
    Ok(match written.map_err(failed)? {
        WriteResult::Applied { revision } => json!({ "status": "applied", "revision": revision }),
        WriteResult::Pending { mutation_id } => pending(&mutation_id),
    })
}

fn pending(mutation_id: &str) -> Value {
    json!({ "status": "pending", "mutation_id": mutation_id })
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

/// `{"status": "not_found"}`, `{"status": "deleted"}` or `{"status": "pending", "mutation_id"}`.
fn delete_record(node: &Node, req: &Request) -> Result<Value, String> {
    let deleted = node.delete_record(
        &req.text("database")?,
        &req.text("schema")?,
        &req.text("hash")?,
        req.optional("range"),
    );
    Ok(match deleted.map_err(failed)? {
        DeleteResult::NotFound => json!({ "status": "not_found" }),
        DeleteResult::Deleted => json!({ "status": "deleted" }),
        DeleteResult::Pending { mutation_id } => pending(&mutation_id),
    })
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
