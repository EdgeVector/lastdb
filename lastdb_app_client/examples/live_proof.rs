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

use lastdb_app_client::lastdb_api::{RangeAll, ReadByRange};
use lastdb_app_client::{
    items, node_ops, node_status, retry_key_filling, ChangesRequest, Client, Error, ErrorReason,
    FieldValues, Range, ReadItem, ReadKeyList, ReadResult, ReadResultExt, WriteItem, WriteReply,
};
use serde_json::{json, Map};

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

fn applied(written: WriteReply) -> Result<Vec<String>, String> {
    match written {
        WriteReply::Applied(applied) => Ok(applied.revisions),
        WriteReply::Pending(_) => Err("the write became a proposal".into()),
    }
}

fn item(id: &str, state: &str, n: u32) -> FieldValues {
    let mut fields = Map::new();
    fields.insert("id".into(), json!(id));
    fields.insert("state".into(), json!(state));
    fields.insert("n".into(), json!(n));
    FieldValues(fields)
}

/// The record of `SCHEMA` at the hash `id`.
fn get(id: &str) -> ReadItem {
    ReadItem::ByKey(items::by_key(SCHEMA, items::key(id)))
}

fn create(id: &str, state: &str, n: u32) -> WriteItem {
    WriteItem::Create(items::create(SCHEMA, items::key(id), item(id, state, n)))
}

fn replace(id: &str, state: &str, n: u32, revision: &str) -> WriteItem {
    WriteItem::Replace(items::replace(
        SCHEMA,
        items::key(id),
        item(id, state, n),
        revision,
    ))
}

fn delete(id: &str, revision: &str) -> WriteItem {
    WriteItem::Delete(items::delete(SCHEMA, items::key(id), revision))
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
    let version = client.check_version().map_err(|e| text(&e))?;
    println!(
        "node api_version {} build {}",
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
        status.running && status.daemon_build.is_some(),
        "node_status runs `lastdb status --json` and finds the node with a wrong app socket set",
    )?;
    let ops = node_ops(wait).map_err(|e| text(&e))?;
    check(
        !ops.calls.is_empty(),
        "node_ops runs `lastdb ops --json` and returns the call table",
    )
}

fn refuses_a_long_list(client: &Client) -> Result<(), String> {
    let reads = vec![get("a"); 65];
    check(
        matches!(client.read(&reads), Err(Error::Request(_))),
        "a list of 65 reads is refused before it is sent",
    )
}

fn writes_and_reads(client: &Client) -> Result<Vec<String>, String> {
    let created = client
        .write(
            &[
                create("a", "open", 1),
                create("b", "open", 2),
                create("c", "closed", 3),
            ],
            None,
        )
        .map_err(|e| text(&e))?;
    let revisions = applied(created)?;
    check(
        revisions.len() == 3,
        "a write of three creates reports three revisions",
    )?;
    let answers = client.read(&[get("a"), get("zz")]).map_err(|e| text(&e))?;
    let [found, missing] =
        <[ReadResult; 2]>::try_from(answers).map_err(|_| "two results".to_owned())?;
    let page = found.into_records().map_err(|e| text(&e))?;
    check(
        page.records.len() == 1
            && page.records[0].revision == revisions[0]
            && page.records[0].record.0["state"] == "open",
        "a read by key returns the record and its revision",
    )?;
    check(
        matches!(&missing, ReadResult::Records(page) if page.records.is_empty()),
        "a read of a missing key is an empty page",
    )?;
    Ok(revisions)
}

fn conflicts(client: &Client, revisions: &[String]) -> Result<(), String> {
    let replaced = client
        .write(&[replace("a", "open", 10, &revisions[0])], None)
        .map_err(|e| text(&e))?;
    let fresh = applied(replaced)?;
    check(
        fresh[0] != revisions[0],
        "a replace with the current revision gives a new revision",
    )?;
    let stale = client.write(&[replace("a", "open", 11, &revisions[0])], None);
    let reason = match &stale {
        Err(Error::Conflict(error)) => (error.error.reason, error.error.index),
        _ => (None, None),
    };
    check(
        reason == (Some(ErrorReason::Revision), Some(0)),
        "a replace with a stale revision is Error::Conflict, reason revision, index 0",
    )?;
    let again = client.write(&[create("a", "open", 12)], None);
    check(
        matches!(&again, Err(Error::Conflict(error)) if error.error.reason == Some(ErrorReason::Exists)),
        "a create over a record is Error::Conflict, reason exists",
    )
}

fn marked_field(client: &Client) -> Result<(), String> {
    let read = ReadItem::ByRange(ReadByRange {
        via: Some("state".into()),
        ..items::by_range(
            SCHEMA,
            Range::All(RangeAll {
                hash: "open".into(),
            }),
        )
    });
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
        let read = ReadItem::KeyList(ReadKeyList {
            limit: Some(2),
            cursor: cursor.clone(),
            ..items::key_list(SCHEMA)
        });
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
        .changes(&ChangesRequest {
            after: Some(0),
            schemas: Some(vec![SCHEMA.into()]),
            ..ChangesRequest::default()
        })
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
        .write(&[delete("c", &revisions[2])], None)
        .map_err(|e| text(&e))?;
    applied(deleted)?;
    let next = client
        .changes(&ChangesRequest {
            after: Some(all.through),
            schemas: Some(vec![SCHEMA.into()]),
            ..ChangesRequest::default()
        })
        .map_err(|e| text(&e))?;
    check(
        next.changes
            .iter()
            .any(|c| c.key.hash.as_deref() == Some("c") && c.deleted),
        "the changes after the saved position show the delete",
    )
}
