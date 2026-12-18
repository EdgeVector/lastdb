//! The proof program of `scripts/operations/app_client_proof.py`. It runs against a real node.
//!
//! `live_proof discover` only finds the socket and checks the API version. `live_proof full` (the
//! default) writes, reads, conflicts, reads through a marked field, lists keys and follows the
//! changes feed, then the schema-absent code, the schema list, the retry, reads and writes
//! longer than one call, and inline files. `child-bind` and `grants` prove `app_bind`, the
//! mailbox and the databases actions. A failed check exits with a non-zero status and a message.

use std::process::ExitCode;

use lastdb_app_client::lastdb_api::{
    FieldValues, KeyInput, Range, RangeAll, ReadByKey, ReadByRange, ReadKeyList, ReadKeysPage,
    ReadRecordsPage, SchemaName, WriteCreate, WriteDelete, WriteReplace,
};
use lastdb_app_client::{
    ApiError, CallOptions, ChangesRequest, Client, Error, ErrorReason, ReadItem, ReadRequest,
    ReadResult, WriteItem, WriteReply, WriteRequest,
};
use serde_json::{Map, Number, Value};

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

fn key(hash: &str) -> KeyInput {
    KeyInput::new(hash.to_owned())
}

fn item(id: &str, state: &str, n: u32) -> FieldValues {
    let mut fields = Map::new();
    fields.insert("id".into(), Value::String(id.to_owned()));
    fields.insert("state".into(), Value::String(state.to_owned()));
    fields.insert("n".into(), Value::Number(Number::from(n)));
    FieldValues(fields)
}

fn by_key(schema: &str, id: &str) -> ReadItem {
    ReadItem::ByKey(ReadByKey::new(SchemaName(schema.to_owned()), key(id)))
}

fn key_list(schema: &str, limit: Option<usize>, cursor: Option<String>) -> ReadItem {
    let mut list = ReadKeyList::new(SchemaName(schema.to_owned()));
    list.limit = limit;
    list.cursor = cursor;
    ReadItem::KeyList(list)
}

/// The record of `SCHEMA` at the hash `id`.
fn get(id: &str) -> ReadItem {
    by_key(SCHEMA, id)
}

fn new_record(id: &str, state: &str, n: u32) -> WriteCreate {
    WriteCreate::new(SchemaName(SCHEMA.to_owned()), key(id), item(id, state, n))
}

fn create(id: &str, state: &str, n: u32) -> WriteItem {
    WriteItem::Create(new_record(id, state, n))
}

fn replacement(id: &str, state: &str, n: u32, revision: &str) -> WriteReplace {
    WriteReplace::new(
        SchemaName(SCHEMA.to_owned()),
        key(id),
        item(id, state, n),
        revision.to_owned(),
    )
}

fn replace(id: &str, state: &str, n: u32, revision: &str) -> WriteItem {
    WriteItem::Replace(replacement(id, state, n, revision))
}

fn delete(id: &str, revision: &str) -> WriteItem {
    WriteItem::Delete(WriteDelete::new(
        SchemaName(SCHEMA.to_owned()),
        key(id),
        revision.to_owned(),
    ))
}

/// One read list through the generated `read`.
fn read(client: &Client, reads: Vec<ReadItem>) -> Result<Vec<ReadResult>, Error> {
    Ok(client
        .read(&ReadRequest::new(reads), &CallOptions::NONE)?
        .results)
}

/// One write list through the generated `write`.
fn write(client: &Client, mutations: Vec<WriteItem>) -> Result<WriteReply, Error> {
    client.write(&WriteRequest::new(mutations), &CallOptions::NONE)
}

fn applied(written: WriteReply) -> Result<Vec<String>, String> {
    match written {
        WriteReply::Applied(applied) => Ok(applied.revisions),
        WriteReply::Pending(_) => Err("the write became a proposal".into()),
        _ => Err("a write reply this build does not know".into()),
    }
}

/// The page of one read answer, or its refusal.
fn records(answer: ReadResult) -> Result<ReadRecordsPage, Error> {
    match answer {
        ReadResult::Records(page) => Ok(page),
        ReadResult::Keys(_) => Err(Error::Unexpected(
            "a key page answered a record read".into(),
        )),
        ReadResult::Error(envelope) => Err(Error::Api(Box::new(ApiError::item(&envelope)))),
        _ => Err(Error::Unexpected(
            "a read result this build does not know".into(),
        )),
    }
}

fn keys(answer: ReadResult) -> Result<ReadKeysPage, Error> {
    match answer {
        ReadResult::Keys(page) => Ok(page),
        ReadResult::Records(_) => Err(Error::Unexpected(
            "a record page answered a key list".into(),
        )),
        ReadResult::Error(envelope) => Err(Error::Api(Box::new(ApiError::item(&envelope)))),
        _ => Err(Error::Unexpected(
            "a read result this build does not know".into(),
        )),
    }
}

fn first(client: &Client, reads: Vec<ReadItem>) -> Result<ReadResult, String> {
    read(client, reads)
        .map_err(|e| text(&e))?
        .into_iter()
        .next()
        .ok_or_else(|| "a read list answered nothing".to_owned())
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
        "child-bind" => return parity::child_bind_and_mailbox(),
        "grants" => return parity::grants_and_publication(),
        _ => {}
    }
    let client = Client::connect("app-client-proof").map_err(|e| text(&e))?;
    println!("socket: {}", client.socket().display());
    let version = client.check_version().map_err(|e| text(&e))?;
    println!(
        "node app_api_version {} build {}",
        version.app_api_version, version.build
    );
    if mode == "discover" {
        return Ok(());
    }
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

fn writes_and_reads(client: &Client) -> Result<Vec<String>, String> {
    let created = write(
        client,
        vec![
            create("a", "open", 1),
            create("b", "open", 2),
            create("c", "closed", 3),
        ],
    )
    .map_err(|e| text(&e))?;
    let revisions = applied(created)?;
    check(
        revisions.len() == 3,
        "a write of three creates reports three revisions",
    )?;
    let answers = read(client, vec![get("a"), get("zz")]).map_err(|e| text(&e))?;
    let [found, missing] =
        <[ReadResult; 2]>::try_from(answers).map_err(|_| "two results".to_owned())?;
    let page = records(found).map_err(|e| text(&e))?;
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
    let before = records(first(client, vec![get("a")])?).map_err(|e| text(&e))?;
    let schema = SchemaName(SCHEMA.to_owned());
    let mut edit = lastdb_app_client::RecordUpdate::new(schema, &before.records[0]);
    edit.set.0.insert("n".into(), Value::from(10));
    let replaced = client
        .update(edit, &CallOptions::NONE)
        .map_err(|e| text(&e))?;
    let after = records(first(client, vec![get("a")])?).map_err(|e| text(&e))?;
    check(
        after.records[0].record == item("a", "open", 10),
        "update keeps the id and marked state when only n changes",
    )?;
    let fresh = applied(replaced)?;
    check(
        fresh[0] != revisions[0],
        "a replace with the current revision gives a new revision",
    )?;
    let stale = write(client, vec![replace("a", "open", 11, &revisions[0])]);
    let reason = stale
        .as_ref()
        .err()
        .and_then(Error::api)
        .filter(|error| error.is_conflict())
        .map(|error| (error.error.reason, error.error.index));
    check(
        reason == Some((Some(ErrorReason::Revision), Some(0))),
        "a replace with a stale revision is the conflict code, reason revision, index 0",
    )?;
    let again = write(client, vec![create("a", "open", 12)]);
    check(
        again
            .as_ref()
            .err()
            .and_then(Error::api)
            .is_some_and(|error| {
                error.is_conflict() && error.error.reason == Some(ErrorReason::Exists)
            }),
        "a create over a record is the conflict code, reason exists",
    )
}

/// The node answers `key_filling` while it fills the marked field; the generated client sends
/// the read again after `Retry-After`, so one call returns the page.
fn marked_field(client: &Client) -> Result<(), String> {
    let mut by_state = ReadByRange::new(
        SchemaName(SCHEMA.to_owned()),
        Range::All(RangeAll::new("open".into())),
    );
    by_state.via = Some("state".into());
    let read_by_state = ReadItem::ByRange(by_state);
    let page = records(first(client, vec![read_by_state])?).map_err(|e| text(&e))?;
    let mut found: Vec<String> = page
        .records
        .iter()
        .filter_map(|record| record.key.hash.clone())
        .collect();
    found.sort();
    check(
        found == ["a", "b"],
        "a read through the marked field `state` returns the two open records",
    )
}

fn key_list_pages(client: &Client) -> Result<(), String> {
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let page = keys(first(
            client,
            vec![key_list(SCHEMA, Some(2), cursor.take())],
        )?)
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

fn changes_after(after: u64) -> ChangesRequest {
    let mut request = ChangesRequest::new();
    request.after = Some(after);
    request.schemas = Some(vec![SCHEMA.into()]);
    request
}

fn changes_and_delete(client: &Client, revisions: &[String]) -> Result<(), String> {
    let all = client
        .changes(&changes_after(0), &CallOptions::NONE)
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
    applied(write(client, vec![delete("c", &revisions[2])]).map_err(|e| text(&e))?)?;
    let next = client
        .changes(&changes_after(all.through), &CallOptions::NONE)
        .map_err(|e| text(&e))?;
    check(
        next.changes
            .iter()
            .any(|c| c.key.hash.as_deref() == Some("c") && c.deleted),
        "the changes after the saved position show the delete",
    )
}
