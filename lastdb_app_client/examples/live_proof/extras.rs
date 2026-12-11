//! The proof of the schema-absent code, the retry, and reads and writes longer than one call.
//! Part of `live_proof`; a function here returns the first failed check as its message.

use std::time::Duration;

use lastdb_app_client::lastdb_api::{DatabasesSchemasRequest, SchemaState};
use lastdb_app_client::{
    fail_on_busy, items, retry_busy, ApiError, Client, Error, ErrorCode, ErrorEnvelope, FileLink,
    FilePatch, ReadItem, ReadResult, ReadResultExt, Retry, WriteCreate, WriteItem, WriteReplace,
    WriteReply,
};

use super::{check, create, delete, get, item, text, SCHEMA};

pub fn schema_absent(client: &Client) -> Result<(), String> {
    let missing = "clientproof/Missing";
    let mut answers = client
        .read(&[
            ReadItem::KeyList(items::key_list(missing)),
            ReadItem::ByKey(items::by_key(missing, items::key("a"))),
            get("a"),
        ])
        .map_err(|e| text(&e))?;
    let absent: Vec<bool> = answers
        .iter()
        .map(|answer| {
            answer
                .refusal()
                .as_ref()
                .is_some_and(ApiError::is_schema_absent)
        })
        .collect();
    check(
        absent == [true, true, false],
        "a key list and a key read of a schema this node lacks fail with is_schema_absent; a schema it has does not",
    )?;
    let code = answers[0].refusal().map(|refusal| refusal.code());
    check(
        code == Some(ErrorCode::SchemaAbsent),
        "the code of that refusal is schema_absent",
    )?;
    let first = answers.remove(0).into_keys();
    check(
        first.is_err_and(|error| error.is_schema_absent() && !error.is_busy()),
        "the same refusal as an Error is_schema_absent and not busy",
    )
}

pub fn list_schemas(client: &Client) -> Result<(), String> {
    let reply = client
        .list_schemas(&DatabasesSchemasRequest::default())
        .map_err(|e| text(&e))?;
    let item = reply.schemas.iter().find(|schema| schema.name == SCHEMA);
    check(
        item.is_some_and(|schema| {
            let held = schema.fields.as_deref().unwrap_or_default();
            ["id", "state", "n"]
                .iter()
                .all(|field| held.iter().any(|name| name == field))
        }),
        "list_schemas lists the declared schema with its fields",
    )?;
    check(
        item.is_some_and(|schema| {
            schema.owner_app_id.as_deref() == Some("clientproof")
                && schema.identity_hash.is_some()
                && schema.state == SchemaState::Available
        }),
        "that entry names its owner app and identity hash, and its state is available",
    )
}

const MADE_HERE: &str = "a busy refusal made by the proof program, not by the node";

fn busy_error(retry_after: Option<u64>) -> Error {
    Error::Api(ApiError {
        status: 503,
        error: lastdb_app_client::lastdb_api::Error::new(ErrorCode::Busy, MADE_HERE),
        retry_after,
    })
}

/// The node is not made busy here: no cheap way exists to make a real node answer `busy`. The loop
/// runs against real answers (success, a real conflict, a real schema_absent) and against busy
/// refusals the program makes itself, so what is proved is the count of runs and the codes.
pub fn retries(client: &Client) -> Result<(), String> {
    let fast = Retry::new(5, Duration::from_millis(1));
    let read = || -> Result<_, Error> { client.read(&[get("a")])?.remove(0).into_records() };
    let mut runs = 0;
    let page = retry_busy(fast, || {
        runs += 1;
        if runs < 3 {
            return Err(busy_error(if runs == 1 { Some(0) } else { None }));
        }
        read()
    })
    .map_err(|e| text(&e))?;
    check(
        runs == 3 && page.records.len() == 1,
        "retry_busy runs a call again after two busy refusals and returns the real read",
    )?;
    let mut spent = 0;
    let out: Result<(), Error> = retry_busy(Retry::new(3, Duration::from_millis(1)), || {
        spent += 1;
        Err(busy_error(None))
    });
    check(
        spent == 3 && out.is_err_and(|error| error.is_busy()),
        "retry_busy stops at its attempts and returns the busy refusal",
    )?;
    let mut writes = 0;
    let conflict = retry_busy(fast, || {
        writes += 1;
        client.write(&[create("a", "open", 9)], None)
    });
    check(
        writes == 1 && matches!(&conflict, Err(error) if error.is_conflict() && !error.is_busy()),
        "a real conflict is returned at once: one run, never resent",
    )?;
    let mut absent = 0;
    let refused = retry_busy(fast, || {
        absent += 1;
        client
            .read(&[ReadItem::KeyList(items::key_list("clientproof/Missing"))])?
            .remove(0)
            .into_keys()
    });
    check(
        absent == 1 && refused.is_err_and(|error| error.is_schema_absent()),
        "a real schema_absent refusal is returned at once: one run",
    )?;
    let made = vec![ReadResult::Error(ErrorEnvelope {
        error: lastdb_app_client::lastdb_api::Error::new(ErrorCode::Upgrading, MADE_HERE),
    })];
    check(
        fail_on_busy(made).is_err_and(|error| error.is_busy())
            && fail_on_busy(client.read(&[get("a")]).map_err(|e| text(&e))?).is_ok(),
        "fail_on_busy turns a busy item of a read list into an error and passes real answers",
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
    let answers = client
        .read_many(&reads, Retry::default())
        .map_err(|e| text(&e))?;
    check(
        answers.len() == 150
            && answers
                .iter()
                .enumerate()
                .all(|(at, answer)| holds(answer, ids[at % 3])),
        "read_many splits 150 reads into calls of 64, 64 and 22 and returns the answers in order",
    )?;
    check(
        client
            .read_many(&[], Retry::default())
            .is_ok_and(|none| none.is_empty()),
        "read_many of an empty list is an empty list",
    )
}

fn bulk(prefix: &str, state: &str, count: u32) -> Vec<WriteItem> {
    (0..count)
        .map(|at| create(&format!("{prefix}-{at:03}"), state, at))
        .collect()
}

fn present(client: &Client, prefix: &str, count: u32) -> Result<Vec<bool>, String> {
    let reads: Vec<ReadItem> = (0..count)
        .map(|at| get(&format!("{prefix}-{at:03}")))
        .collect();
    let answers = client
        .read_many(&reads, Retry::default())
        .map_err(|e| text(&e))?;
    Ok(answers
        .iter()
        .map(|answer| matches!(answer, ReadResult::Records(page) if !page.records.is_empty()))
        .collect())
}

pub fn split_writes(client: &Client) -> Result<(), String> {
    let done = client
        .write_many(&bulk("bulk", "bulk", 100), Retry::default())
        .map_err(|e| e.to_string())?;
    check(
        done.batches.len() == 2
            && done.batches[0].mutations == (0..64)
            && done.batches[1].mutations == (64..100),
        "write_many splits 100 mutations into batches 0..64 and 64..100",
    )?;
    let revisions = done.revisions();
    let reads: Vec<ReadItem> = (0..100).map(|at| get(&format!("bulk-{at:03}"))).collect();
    let back: Vec<Option<String>> = client
        .read_many(&reads, Retry::default())
        .map_err(|e| text(&e))?
        .into_iter()
        .map(|answer| {
            let page = answer.into_records().ok()?;
            Some(page.records.into_iter().next()?.revision)
        })
        .collect();
    check(
        revisions.len() == 100 && back == revisions.iter().cloned().map(Some).collect::<Vec<_>>(),
        "the 100 revisions of the split write are one for each mutation, in list order",
    )?;
    let mut second = bulk("part", "part", 100);
    second[70] = create("bulk-005", "part", 5);
    let Err(stopped) = client.write_many(&second, Retry::default()) else {
        return Err("the split write over an existing key did not fail".into());
    };
    check(
        stopped.written.len() == 1
            && stopped.written[0].mutations == (0..64)
            && stopped.failed == (64..100)
            && stopped.not_attempted == (100..100)
            && stopped.error.is_conflict()
            && stopped.conflict_index() == Some(70),
        "a failed split write reports batch 0..64 written, 64..100 failed, a conflict at mutation 70",
    )?;
    let there = present(client, "part", 100)?;
    check(
        there.iter().take(64).all(|one| *one) && there.iter().skip(64).all(|one| !*one),
        "the split list is not atomic: the 64 written stay, the failed batch wrote none",
    )?;
    let WriteReply::Applied(kept) = &stopped.written[0].written else {
        return Err("the written batch was not applied".into());
    };
    let deletes: Vec<WriteItem> = (0..100)
        .map(|at| (format!("bulk-{at:03}"), revisions[at as usize].clone()))
        .chain((0..64).map(|at| (format!("part-{at:03}"), kept.revisions[at as usize].clone())))
        .map(|(id, revision)| delete(&id, &revision))
        .collect();
    let cleaned = client
        .write_many(&deletes, Retry::default())
        .map_err(|e| e.to_string())?;
    check(
        cleaned.batches.len() == 3 && cleaned.revisions().len() == 164,
        "write_many deletes the 164 records in three batches",
    )
}

pub fn inline_files(client: &Client) -> Result<(), String> {
    let payload = b"hello inline";
    let path = std::env::temp_dir().join(format!("lastdb-inline-proof-{}.txt", std::process::id()));
    std::fs::write(&path, payload).map_err(|e| format!("write inline proof file: {e}"))?;
    let link = FileLink {
        path: path.to_string_lossy().into_owned(),
        name: Some("note.txt".into()),
        media_type: Some("text/plain".into()),
    };
    let created = client.write(
        &[WriteItem::Create(WriteCreate {
            inline_file: Some(link),
            ..items::create(SCHEMA, items::key("inline"), item("inline", "open", 1))
        })],
        None,
    );
    let _ = std::fs::remove_file(&path);
    let rev1 = super::applied(created.map_err(|e| text(&e))?)?.remove(0);
    let page = client
        .read(&[get("inline")])
        .map_err(|e| text(&e))?
        .remove(0)
        .into_records()
        .map_err(|e| text(&e))?;
    let inline = page
        .records
        .first()
        .and_then(|record| record.inline_file.as_ref());
    check(
        inline.is_some_and(|f| {
            f.name.as_deref() == Some("note.txt")
                && f.media_type.as_deref() == Some("text/plain")
                && f.size == 12
                && f.sha256 == "967fe3ca9dc3a679ec230dcc45677f090044e6bc1524855e741fc47bdf7d2323"
                && f.data == "aGVsbG8gaW5saW5l"
        }),
        "an inline_file is fetched along with the record as base64 data",
    )?;
    let rev2 = super::applied(
        client
            .write(
                &[WriteItem::Replace(WriteReplace {
                    inline_file: FilePatch::Clear,
                    ..items::replace(
                        SCHEMA,
                        items::key("inline"),
                        item("inline", "open", 2),
                        &rev1,
                    )
                })],
                None,
            )
            .map_err(|e| text(&e))?,
    )?
    .remove(0);
    let cleared = client
        .read(&[get("inline")])
        .map_err(|e| text(&e))?
        .remove(0)
        .into_records()
        .map_err(|e| text(&e))?;
    check(
        cleared
            .records
            .first()
            .is_some_and(|record| record.inline_file.is_none()),
        "clear_inline_file removes inline_file on replace",
    )?;
    client
        .write(&[delete("inline", &rev2)], None)
        .map_err(|e| text(&e))?;
    Ok(())
}
