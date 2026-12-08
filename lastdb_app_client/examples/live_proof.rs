//! The proof program of `scripts/operations/app_client_proof.py`. It runs against a real node.
//!
//! `live_proof discover` only finds the socket and checks the API version. `live_proof cli` runs
//! `lastdb status --json` and `lastdb ops --json` through the crate with a wrong app socket in the
//! environment. `live_proof full` (the default) writes, reads, conflicts, reads through a marked
//! field, lists keys and follows the changes feed, then the schema-absent code, the schema list, the retry, and
//! reads and writes that are longer than one call. A failed check exits with a non-zero status
//! and a message.

use std::process::ExitCode;
use std::time::Duration;

use lastdb_app_client::{
    node_ops, node_status, retry_key_filling, Answer, Changes, Client, Error, Key, Read, Write,
    Written, API_VERSION,
};
use serde_json::{json, Value};

#[path = "live_proof/extras.rs"]
mod extras;
#[path = "live_proof/parity.rs"]
mod parity;

const SCHEMA: &str = "clientproof/Item";

fn check(ok: bool, what: &str) -> Result<(), String> {
    if ok {
        println!("ok: {what}");
        Ok(())
    } else {
        Err(format!("failed: {what}"))
    }
}

fn text(error: &Error) -> String {
    error.to_string()
}

fn applied(written: Written) -> Result<Vec<String>, String> {
    match written {
        Written::Applied { revisions } => Ok(revisions),
        Written::Pending { .. } => Err("the write became a proposal".into()),
    }
}

fn item(id: &str, state: &str, n: u32) -> Value {
    json!({ "id": id, "state": state, "n": n })
}

fn main() -> ExitCode {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "full".into());
    match run(&mode) {
        Ok(()) => {
            println!("app client proof passed ({mode})");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("app client proof FAILED ({mode}): {message}");
            ExitCode::FAILURE
        }
    }
}

fn run(mode: &str) -> Result<(), String> {
    match mode {
        "cli" => return node_facts(),
        "child-bind" => return parity::child_bind_and_mailbox(),
        "grants" => return parity::grants_and_publication(),
        _ => {}
    }
    let client = Client::connect("app-client-proof").map_err(|e| text(&e))?;
    println!("socket: {}", client.socket().display());
    let version = client
        .require_api_version(API_VERSION)
        .map_err(|e| text(&e))?;
    println!(
        "node api_version {} build {:?}",
        version.api_version, version.build
    );
    if mode == "discover" {
        return Ok(());
    }
    refuses_a_long_list(&client)?;
    let revisions = writes_and_reads(&client)?;
    conflicts(&client, &revisions)?;
    marked_field(&client)?;
    key_list_pages(&client)?;
    changes_and_delete(&client, &revisions)?;
    extras::schema_absent(&client)?;
    extras::list_schemas(&client)?;
    extras::retries(&client)?;
    extras::split_reads(&client)?;
    extras::split_writes(&client)?;
    extras::inline_files(&client)
}

fn node_facts() -> Result<(), String> {
    let wait = Duration::from_secs(30);
    let status = node_status(wait).map_err(|e| text(&e))?;
    check(
        status["running"] == true && status["daemon_build"].is_string(),
        "node_status runs `lastdb status --json` and finds the node with a wrong app socket set",
    )?;
    let ops = node_ops(wait).map_err(|e| text(&e))?;
    check(
        ops["calls"]
            .as_array()
            .is_some_and(|calls| !calls.is_empty()),
        "node_ops runs `lastdb ops --json` and returns the call table",
    )
}

fn refuses_a_long_list(client: &Client) -> Result<(), String> {
    let reads = vec![Read::key(SCHEMA, Key::hash("a")); 65];
    check(
        matches!(client.read(&reads), Err(Error::Request(_))),
        "a list of 65 reads is refused before it is sent",
    )
}

fn writes_and_reads(client: &Client) -> Result<Vec<String>, String> {
    let created = client
        .write(
            &[
                Write::create(SCHEMA, Key::hash("a"), item("a", "open", 1)),
                Write::create(SCHEMA, Key::hash("b"), item("b", "open", 2)),
                Write::create(SCHEMA, Key::hash("c"), item("c", "closed", 3)),
            ],
            None,
        )
        .map_err(|e| text(&e))?;
    let revisions = applied(created)?;
    check(
        revisions.len() == 3,
        "a write of three creates reports three revisions",
    )?;
    let answers = client
        .read(&[
            Read::key(SCHEMA, Key::hash("a")),
            Read::key(SCHEMA, Key::hash("zz")),
        ])
        .map_err(|e| text(&e))?;
    let [found, missing] =
        <[Answer; 2]>::try_from(answers).map_err(|_| "two answers".to_owned())?;
    let page = found.into_records().map_err(|e| text(&e))?;
    check(
        page.records.len() == 1
            && page.records[0].revision == revisions[0]
            && page.records[0].record["state"] == "open",
        "a read by key returns the record and its revision",
    )?;
    check(
        matches!(&missing, Answer::Records(page) if page.records.is_empty()),
        "a read of a missing key is an empty page",
    )?;
    Ok(revisions)
}

fn conflicts(client: &Client, revisions: &[String]) -> Result<(), String> {
    let replaced = client
        .write(
            &[Write::replace(
                SCHEMA,
                Key::hash("a"),
                item("a", "open", 10),
                &revisions[0],
            )],
            None,
        )
        .map_err(|e| text(&e))?;
    let fresh = applied(replaced)?;
    check(
        fresh[0] != revisions[0],
        "a replace with the current revision gives a new revision",
    )?;
    let stale = client.write(
        &[Write::replace(
            SCHEMA,
            Key::hash("a"),
            item("a", "open", 11),
            &revisions[0],
        )],
        None,
    );
    let reason = match &stale {
        Err(Error::Conflict(error)) => (error.reason.clone(), error.index),
        _ => (None, None),
    };
    check(
        reason == (Some("revision".into()), Some(0)),
        "a replace with a stale revision is Error::Conflict, reason revision, index 0",
    )?;
    let again = client.write(
        &[Write::create(SCHEMA, Key::hash("a"), item("a", "open", 12))],
        None,
    );
    check(
        matches!(&again, Err(Error::Conflict(error)) if error.reason.as_deref() == Some("exists")),
        "a create over a record is Error::Conflict, reason exists",
    )
}

fn marked_field(client: &Client) -> Result<(), String> {
    let read = Read::range(SCHEMA, json!({ "hash": "open" })).via("state");
    let page = retry_key_filling(30, || {
        client
            .read(std::slice::from_ref(&read))?
            .remove(0)
            .into_records()
    })
    .map_err(|e| text(&e))?;
    let mut keys: Vec<String> = page
        .records
        .iter()
        .filter_map(|record| record.key.hash.clone())
        .collect();
    keys.sort();
    check(
        keys == ["a", "b"],
        "a read through the marked field `state` returns the two open records",
    )
}

fn key_list_pages(client: &Client) -> Result<(), String> {
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let mut read = Read::key_list(SCHEMA).limit(2);
        if let Some(next) = &cursor {
            read = read.cursor(next);
        }
        let page = client
            .read(&[read])
            .map_err(|e| text(&e))?
            .remove(0)
            .into_keys()
            .map_err(|e| text(&e))?;
        seen.extend(page.keys.iter().filter_map(|key| key.hash.clone()));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    seen.sort();
    check(
        seen == ["a", "b", "c"],
        "the key list pages through a cursor, two keys at a time",
    )
}

fn changes_and_delete(client: &Client, revisions: &[String]) -> Result<(), String> {
    let all = client
        .changes(&Changes::default().after(0).schemas(&[SCHEMA]))
        .map_err(|e| text(&e))?;
    check(
        !all.gap
            && all.through <= all.head
            && all
                .changes
                .iter()
                .any(|c| c.key.hash.as_deref() == Some("c")),
        "the changes feed names the written keys and has no gap",
    )?;
    let deleted = client
        .write(
            &[Write::delete(SCHEMA, Key::hash("c"), &revisions[2])],
            None,
        )
        .map_err(|e| text(&e))?;
    applied(deleted)?;
    let next = client
        .changes(&Changes::default().after(all.through).schemas(&[SCHEMA]))
        .map_err(|e| text(&e))?;
    check(
        next.changes
            .iter()
            .any(|c| c.key.hash.as_deref() == Some("c") && c.deleted),
        "the changes after the saved position show the delete",
    )
}
