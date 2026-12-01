//! The commit log line of `lastdb status`, from `/api/status`, and the warm set
//! line, from `/api/db/native-status`.

use std::path::Path;
use std::time::Duration;

use fold_db::storage::disk_pack::{NODE_MARKER, RECORD_NODE_BYTES};
use serde_json::{json, Value};

use super::snapshot_line::size;
use super::uds_client::{get_path_retry, parse_json_response};

pub(crate) fn commit_log_line(log: &Value) -> Option<String> {
    let n = |k: &str| log[k].as_u64();
    Some(format!(
        "Commit log: {} flushes, mean {} µs, slowest {} µs; {} commits ({} bytes) not yet in a run",
        n("flushes")?,
        n("mean_flush_micros")?,
        n("slowest_flush_micros")?,
        n("memory_commits")?,
        n("memory_bytes")?
    ))
}

/// The warm set counters from `/api/db/native-status`. `hits` and `misses`
/// count record fetches since the daemon started: a hit is answered from
/// memory, a miss from disk. `None` when the daemon is not serving.
pub(crate) fn warm_set(running: bool, socket: &Path, budget: Duration) -> Option<Value> {
    if !running {
        return None;
    }
    let raw = get_path_retry(socket, "/api/db/native-status", budget).ok()?;
    let native = parse_json_response(&raw, "native status").ok()?;
    let disk = native.get("native_disk")?;
    let n = |k: &str| disk[k].as_u64();
    let bytes = |k: &str| disk["core_warm_bytes"][k].as_u64();
    Some(json!({
        "records": n("warm_records")?,
        "used_bytes": bytes("used_bytes")?,
        "limit_bytes": bytes("limit_bytes")?,
        "hits": n("core_warm_hits")?,
        "misses": n("core_warm_misses")?,
        "purged": n("core_warm_purged")?,
    }))
}

pub(crate) fn warm_set_line(warm: &Value) -> Option<String> {
    let n = |k: &str| warm[k].as_u64();
    let (hits, misses) = (n("hits")?, n("misses")?);
    let fetches = hits.saturating_add(misses);
    let share = if fetches == 0 {
        String::from("no fetches yet")
    } else {
        format!("{:.1}% from memory", hits as f64 * 100.0 / fetches as f64)
    };
    Some(format!(
        "Warm set: {} records, {} of {}; {hits} hits, {misses} misses ({share}); {} purged",
        n("records")?,
        size(n("used_bytes")?),
        size(n("limit_bytes")?),
        n("purged")?
    ))
}

/// The database lines of `lastdb status`, from `databases` of `/api/status`: how many are
/// open, each one whose store did not open, with the cause, and each one that waits for its
/// birth. The node serves the others.
fn database_lines(databases: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(open) = databases["open"].as_u64() {
        lines.push(format!("Databases: {open} open"));
    }
    for database in databases["all"].as_array().into_iter().flatten() {
        let Some(id) = database["id"].as_str() else {
            continue;
        };
        let default = if database["default"].as_bool() == Some(true) {
            " (default)"
        } else {
            ""
        };
        let state = database["state"].as_str().unwrap_or("?");
        let spool = match (
            database["spool_head"].as_u64(),
            database["spool_acked"].as_u64(),
        ) {
            (Some(head), Some(acked)) => format!(", spool {acked} of {head} sent"),
            _ => String::new(),
        };
        lines.push(format!("Database {id}{default}: {state}{spool}"));
    }
    for database in databases["unavailable"].as_array().into_iter().flatten() {
        lines.push(format!(
            "Database {} is unavailable: {}",
            database["id"].as_str().unwrap_or("?"),
            database["error"].as_str().unwrap_or("?")
        ));
    }
    for database in databases["waiting"].as_array().into_iter().flatten() {
        lines.push(format!(
            "Database {} is not open yet: {}",
            database["id"].as_str().unwrap_or("?"),
            database["error"].as_str().unwrap_or("?")
        ));
    }
    if let Some(error) = databases["registry_error"].as_str() {
        lines.push(format!("Databases: {error}"));
    }
    lines
}

/// Print the warm set line and the database lines of `lastdb status`.
pub(crate) fn print_local(warm: Option<&Value>, status: Option<&Value>) {
    if let Some(line) = warm.and_then(warm_set_line) {
        println!("{line}");
    }
    for line in status
        .iter()
        .flat_map(|status| database_lines(&status["databases"]))
    {
        println!("{line}");
    }
}

/// What this node's key may do in a database now: the words of the row's `may` that are
/// true. A database whose store is not open reports none.
pub(super) fn held_words(database: &Value) -> String {
    let may = database["may"].as_object().into_iter().flatten();
    let held = may.filter(|(_, on)| on.as_bool() == Some(true));
    let words: Vec<&str> = held.map(|(word, _)| word.as_str()).collect();
    if words.is_empty() {
        "-".into()
    } else {
        words.join(",")
    }
}

pub(super) fn has_record_store_marker(home: &Path) -> bool {
    if let Some(default_id) = read_default_database_id(home) {
        let path = home
            .join("databases")
            .join(default_id)
            .join("data")
            .join(NODE_MARKER);
        if std::fs::read(path).ok().as_deref() == Some(RECORD_NODE_BYTES) {
            return true;
        }
    }
    let Ok(entries) = std::fs::read_dir(home.join("databases")) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path().join("data").join(NODE_MARKER);
        std::fs::read(path).ok().as_deref() == Some(RECORD_NODE_BYTES)
    })
}

fn read_default_database_id(home: &Path) -> Option<String> {
    let bytes = std::fs::read(home.join("databases").join("registry.json")).ok()?;
    let registry: Value = serde_json::from_slice(&bytes).ok()?;
    registry["default_id"].as_str().map(str::to_owned)
}
