//! The proof of the schema-absent code, the schema list, the retry, reads and writes longer than
//! one call, and inline files. Part of `live_proof`; a function here returns the first failed
//! check as its message.

use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::thread::JoinHandle;
use std::time::Duration;

use lastdb_app_client::lastdb_api::{DatabasesSchemasRequest, FileLink, FilePatch, SchemaState};
use lastdb_app_client::{
    ApiError, CallOptions, Client, Error, ErrorCode, ReadItem, ReadResult, Retry, WriteItem,
    WriteReply,
};

use super::{
    applied, by_key, check, create, delete, first, get, key_list, new_record, read, records,
    replacement, text, write, SCHEMA,
};

/// A socket that answers each connection with the next canned reply and keeps the raw
/// requests. It stands in for a node where a real node cannot be made to answer a code.
pub struct Spy {
    pub path: PathBuf,
    server: JoinHandle<Result<Vec<String>, String>>,
}

impl Spy {
    pub fn start(name: &str, replies: Vec<String>) -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("lastdb-{name}-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).map_err(|e| format!("bind the spy: {e}"))?;
        let server = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for reply in replies {
                let (mut stream, _) = listener.accept().map_err(|e| format!("accept: {e}"))?;
                let mut raw = Vec::new();
                let mut buf = [0_u8; 4096];
                loop {
                    let n = stream.read(&mut buf).map_err(|e| format!("read: {e}"))?;
                    raw.extend_from_slice(&buf[..n]);
                    if n == 0 || complete(&raw) {
                        break;
                    }
                }
                stream
                    .write_all(reply.as_bytes())
                    .map_err(|e| format!("write: {e}"))?;
                seen.push(String::from_utf8_lossy(&raw).into_owned());
            }
            Ok(seen)
        });
        Ok(Self { path, server })
    }

    /// The raw requests the spy answered.
    pub fn finish(self) -> Result<Vec<String>, String> {
        let _ = std::fs::remove_file(&self.path);
        self.server
            .join()
            .map_err(|_| "the spy thread panicked".to_owned())?
    }
}

/// The request head is in and the body has its Content-Length.
fn complete(raw: &[u8]) -> bool {
    let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&raw[..end]).to_ascii_lowercase();
    let length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    raw.len() >= end + 4 + length
}

pub fn reply(status: &str, extra: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

pub fn schema_absent(client: &Client) -> Result<(), String> {
    let missing = "clientproof/Missing";
    let answers = read(
        client,
        vec![
            key_list(missing, None, None),
            by_key(missing, "a"),
            get("a"),
        ],
    )
    .map_err(|e| text(&e))?;
    let refusals: Vec<Option<ApiError>> = answers
        .iter()
        .map(|answer| match answer {
            ReadResult::Error(envelope) => Some(ApiError::item(envelope)),
            _ => None,
        })
        .collect();
    let absent: Vec<bool> = refusals
        .iter()
        .map(|refusal| refusal.as_ref().is_some_and(ApiError::is_schema_absent))
        .collect();
    check(
        absent == [true, true, false],
        "a key list and a key read of a schema this node lacks fail with is_schema_absent; a schema it has does not",
    )?;
    check(
        refusals[0].as_ref().map(ApiError::code) == Some(ErrorCode::SchemaAbsent)
            && refusals[0].as_ref().is_some_and(|r| !r.retryable()),
        "the code of that refusal is schema_absent, which is not retryable",
    )
}

pub fn list_schemas(client: &Client) -> Result<(), String> {
    let reply = client
        .databases_schemas_action(&DatabasesSchemasRequest::default(), &CallOptions::NONE)
        .map_err(|e| text(&e))?;
    let entry = reply.schemas.iter().find(|schema| schema.name == SCHEMA);
    check(
        entry.is_some_and(|schema| {
            let held = schema.fields.as_deref().unwrap_or_default();
            ["id", "state", "n"]
                .iter()
                .all(|field| held.iter().any(|name| name == field))
        }),
        "the schemas action lists the declared schema with its fields",
    )?;
    check(
        entry.is_some_and(|schema| {
            schema.owner_app_id.as_deref() == Some("clientproof")
                && schema.identity_hash.is_some()
                && schema.state == SchemaState::Available
        }),
        "that entry names its owner app and identity hash, and its state is available",
    )
}

/// A real node cannot be made to answer `busy` on demand, so a spy socket answers two `busy`
/// refusals and then the real node's version reply. The generated client must send the call
/// three times. A `conflict` from the spy must come back after one run.
pub fn retries(client: &Client) -> Result<(), String> {
    let version = client.version(&CallOptions::NONE).map_err(|e| text(&e))?;
    let ok = serde_json::to_string(&version).map_err(|e| format!("the version reply: {e}"))?;
    let busy = r#"{"kind":"error","error":{"code":"busy","message":"a busy refusal made by the proof spy","retryable":true}}"#;
    let spy = Spy::start(
        "retry-spy",
        vec![
            reply("503 Service Unavailable", "Retry-After: 0\r\n", busy),
            reply("503 Service Unavailable", "", busy),
            reply("200 OK", "", &ok),
        ],
    )?;
    let spied = Client::at(&spy.path, "retry-spy").with_retry(Retry {
        attempts: 4,
        first_delay: Duration::from_millis(1),
        max_wait: Duration::from_secs(1),
    });
    let answered = spied.version(&CallOptions::NONE);
    let seen = spy.finish()?;
    check(
        seen.len() == 3 && answered.is_ok_and(|reply| reply == version),
        "the client sends a call again after two busy refusals and returns the third answer",
    )?;

    let spy = Spy::start(
        "stop-spy",
        vec![reply("503 Service Unavailable", "", busy); 2],
    )?;
    let stopped = Client::at(&spy.path, "stop-spy")
        .with_retry(Retry {
            attempts: 2,
            first_delay: Duration::from_millis(1),
            max_wait: Duration::from_secs(1),
        })
        .version(&CallOptions::NONE);
    let seen = spy.finish()?;
    check(
        seen.len() == 2 && stopped.is_err_and(|e| e.api().is_some_and(ApiError::is_busy)),
        "the client stops at its attempts and returns the busy refusal",
    )?;

    let conflict = r#"{"kind":"error","error":{"code":"conflict","message":"a conflict made by the proof spy","retryable":false}}"#;
    let spy = Spy::start("conflict-spy", vec![reply("409 Conflict", "", conflict)])?;
    let refused = Client::at(&spy.path, "conflict-spy").version(&CallOptions::NONE);
    let seen = spy.finish()?;
    check(
        seen.len() == 1 && refused.is_err_and(|e| e.code() == Some(ErrorCode::Conflict)),
        "a conflict is returned at once: one run, never resent",
    )
}

fn holds(answer: &ReadResult, id: &str) -> bool {
    match answer {
        ReadResult::Records(page) if id == "nobody" => page.records.is_empty(),
        ReadResult::Records(page) => {
            page.records.len() == 1 && page.records[0].key.hash.as_deref() == Some(id)
        }
        _ => false,
    }
}

pub fn split_reads(client: &Client) -> Result<(), String> {
    let ids = ["a", "b", "nobody"];
    let reads: Vec<ReadItem> = (0..150).map(|at| get(ids[at % 3])).collect();
    let answers = read(client, reads).map_err(|e| text(&e))?;
    check(
        answers.len() == 150
            && answers
                .iter()
                .enumerate()
                .all(|(at, answer)| holds(answer, ids[at % 3])),
        "read splits 150 reads into calls of 64, 64 and 22 and returns the answers in order",
    )
}

const BULK: u32 = 1100;

fn bulk(prefix: &str, state: &str) -> Vec<WriteItem> {
    (0..BULK)
        .map(|at| create(&format!("{prefix}-{at:04}"), state, at))
        .collect()
}

fn present(client: &Client, prefix: &str) -> Result<Vec<Option<String>>, String> {
    let reads: Vec<ReadItem> = (0..BULK)
        .map(|at| get(&format!("{prefix}-{at:04}")))
        .collect();
    Ok(read(client, reads)
        .map_err(|e| text(&e))?
        .into_iter()
        .map(|answer| match answer {
            ReadResult::Records(page) => page.records.into_iter().next().map(|r| r.revision),
            _ => None,
        })
        .collect())
}

pub fn split_writes(client: &Client) -> Result<(), String> {
    let revisions = applied(write(client, bulk("bulk", "bulk")).map_err(|e| text(&e))?)?;
    let back = present(client, "bulk")?;
    check(
        revisions.len() == BULK as usize
            && back == revisions.iter().cloned().map(Some).collect::<Vec<_>>(),
        "write splits 1100 mutations into calls of 1024 and 76; the revisions are one for each mutation, in list order",
    )?;
    let mut second = bulk("part", "part");
    second[1050] = create("bulk-0005", "part", 5);
    let failed = write(client, second);
    let shape = match &failed {
        Err(Error::Split { completed, error }) => Some((*completed, error.api().cloned())),
        _ => None,
    };
    check(
        shape.as_ref().is_some_and(|(completed, refusal)| {
            *completed == 1024
                && refusal
                    .as_ref()
                    .is_some_and(|r| r.is_conflict() && r.error.index == Some(26))
        }),
        "a failed split write reports 1024 mutations committed and a conflict at mutation 26 of the next part",
    )?;
    let there = present(client, "part")?;
    check(
        there.iter().take(1024).all(Option::is_some)
            && there.iter().skip(1024).all(Option::is_none),
        "the split list is not atomic: the 1024 written stay, the failed part wrote none",
    )?;
    let deletes: Vec<WriteItem> = (0..BULK as usize)
        .map(|at| (format!("bulk-{at:04}"), revisions[at].clone()))
        .chain(
            there
                .iter()
                .take(1024)
                .enumerate()
                .filter_map(|(at, rev)| Some((format!("part-{at:04}"), rev.clone()?))),
        )
        .map(|(id, revision)| delete(&id, &revision))
        .collect();
    let cleaned = applied(write(client, deletes).map_err(|e| text(&e))?)?;
    check(
        cleaned.len() == BULK as usize + 1024,
        "write deletes the 2124 records in three calls",
    )
}

pub fn inline_files(client: &Client) -> Result<(), String> {
    let payload = b"hello inline";
    let path = std::env::temp_dir().join(format!("lastdb-inline-proof-{}.txt", std::process::id()));
    std::fs::write(&path, payload).map_err(|e| format!("write inline proof file: {e}"))?;
    let mut link = FileLink::new(path.to_string_lossy().into_owned());
    link.name = Some("note.txt".into());
    link.media_type = Some("text/plain".into());
    let created = write(
        client,
        vec![WriteItem::Create({
            let mut create = new_record("inline", "open", 1);
            create.inline_file = Some(link);
            create
        })],
    );
    let _ = std::fs::remove_file(&path);
    let rev1 = applied(created.map_err(|e| text(&e))?)?.remove(0);
    let page = records(first(client, vec![get("inline")])?).map_err(|e| text(&e))?;
    let inline = page
        .records
        .first()
        .and_then(|record| record.inline_file.as_ref());
    check(
        inline.is_some_and(|f| {
            f.name.as_deref() == Some("note.txt")
                && f.media_type.as_deref() == Some("text/plain")
                && f.size == 12
                && f.blob_id == "967fe3ca9dc3a679ec230dcc45677f090044e6bc1524855e741fc47bdf7d2323"
                && f.data == "aGVsbG8gaW5saW5l"
        }),
        "an inline_file is fetched along with the record as base64 data",
    )?;
    let cleared = WriteItem::Replace({
        let mut replace = replacement("inline", "open", 2, &rev1);
        replace.inline_file = FilePatch::Clear;
        replace
    });
    let rev2 = applied(write(client, vec![cleared]).map_err(|e| text(&e))?)?.remove(0);
    let page = records(first(client, vec![get("inline")])?).map_err(|e| text(&e))?;
    check(
        page.records
            .first()
            .is_some_and(|record| record.inline_file.is_none()),
        "FilePatch::Clear removes inline_file on replace",
    )?;
    let WriteReply::Applied(_) =
        write(client, vec![delete("inline", &rev2)]).map_err(|e| text(&e))?
    else {
        return Err("the delete became a proposal".into());
    };
    Ok(())
}
