# lastdb_app_client

Use `AppClient::connect("my-app")` for app operations and `OwnerClient::connect("admin")`
for administrative tools. The original `Client` remains an alias for `OwnerClient`.
Both honor the launcher socket. Without an explicit socket, app clients select
the app socket and owner clients select the owner socket. The node enforces
permissions on each socket. Administrative calls first request the owner API
version and require an exact match. Health and version discovery remain available
on a mismatch. App operations do not depend on the owner version.

The blocking Rust SDK for the [LastDB app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md).
It reads and writes records, binds app capability sockets, follows changes,
operates on named databases, and executes app-scoped mailbox actions through the
LastDB app socket.

The client is generated from the contract at build time. `build.rs` reads the two OpenAPI
documents of the [`lastdb_api`](https://docs.rs/lastdb_api) contract crate and writes
`$OUT_DIR/generated.rs`: one method for each route of the app socket and the owner socket, and one
for each action of `/app/v6/x/databases` and `/app/v6/x/mailbox` (`databases_create_action`,
`mailbox_sign_action`, ...). The TypeScript SDK `@lastdb/app-sdk` has the same methods. The client
sends each request over the socket using `src/http.rs` and `framing.rs`.

To edit a record, pass the complete row from a read and the same schema and
database. For a named database, also set `edit.database`.

```rust
let mut edit = lastdb_app_client::RecordUpdate::new(schema, &row);
edit.set.0.insert("title".into(), "Plan".into());
edit.remove.push("color".into());
let reply = client.update(edit, &lastdb_app_client::CallOptions::NONE)?;
```

This sends one replacement at the original revision and preserves other fields
and attachments. A changed local revision returns a conflict. A nested value is
replaced in full. Use `serde_json::Value::Null` to store null where allowed.
The SDK copies integer values as integers. For floating-point input, check
`serde_json::Number::from_f64` before building a value so non-finite numbers
cannot become null before the SDK receives them.

The generated client is not committed. Inside the LastDB workspace `build.rs` reads
`contracts/snapshots/lastdb-app-api.openapi.json` and `lastdb-owner-api.openapi.json`. A
packaged crate has no workspace, so before `cargo package` or `cargo publish`
`scripts/release/sdk_contract_copy.sh` copies both files into `lastdb_app_client/contract/`
(ignored by Git, included in the package), and the command takes `--allow-dirty`, because
Cargo counts an ignored file in the package as a change.

The generator (`build/*.rs`) needs only `serde_json`; it runs no other program.

Every request and reply is a type of `lastdb_api`, re-exported at the crate root and as
`lastdb_app_client::lastdb_api`. Every method sends the headers its route declares, returns a
refusal as `Error::Api` with its `ErrorCode`, and retries when the node permits it.
`Retry` uses `retry_after_ms`, then `Retry-After`, then an increasing delay. A batch waits
for the longest delay among failed items. A wait above `max_wait` stops retries.
The client splits a read list over 64 items into several calls. The parts can observe
different revisions. `Error::Split` counts the items answered before the part that failed.
A write list over 1024 mutations is refused with `Error::Request` before anything is sent: a write
is one atomic request. After a read reply, `read` sends again only the items whose result is an
`ErrorEnvelope` with a retryable code (`key_filling`, `busy`, ...), in order, with the same
`Retry` policy, and puts each new result in the item's place; after the last run the refusal
stays in the reply.

The node and the client agree on `APP_API_VERSION`: `Client::check_version` refuses
a node that serves another one. It asks `GET /app/v6/version`, which does not carry `api_version`. An app declares
`"app_api_version": 6` in `lastdb-app.json`; a node binds no app that declares
another version. The client's major version is the app API version, and it names its
`lastdb_api` contract crate exactly.

Add a released version to your Cargo dependencies and commit the app's
`Cargo.lock`. LastDB's app launcher and `lastdb dev exec --as-app` supply
`LASTDB_APP` and `LASTDB_SOCKET_PATH` to the process. Without
`LASTDB_SOCKET_PATH`, the app client uses `<LASTDB_HOME or ~/.lastdb>/apps.sock`.

## Write and read a record

Follow [Create an app and write a record](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md#create-an-app-and-write-a-record)
through `lastdb dev install owner .`. Leave the session running and the starter
schema unchanged. In the `notes-demo` directory, create a Rust binary that
uses the same installed app and its `notes-demo/Note` schema.

```sh
cargo new --bin --vcs none notes-rust
(cd notes-rust && cargo add lastdb_app_client@=7.14.0 serde_json@1)
```

Replace `notes-rust/src/main.rs` with the following program. The launcher supplies
the app ID in `LASTDB_APP` and the app socket in `LASTDB_SOCKET_PATH`. The
argument to `connect` names the client in `X-LastDB-Client`.

```rust
use lastdb_app_client::lastdb_api::{
    FieldValues, KeyInput, ReadByKey, ReadItem, ReadKeyList, ReadRequest, ReadResult, SchemaName,
    WriteCreate, WriteItem, WriteReply, WriteRequest,
};
use lastdb_app_client::{AppClient, CallOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = AppClient::connect("notes-demo")?;
    client.check_version()?;
    let schema = SchemaName("notes-demo/Note".into());
    let id = std::env::args().nth(1).ok_or("supply an unused note ID")?;
    let key = KeyInput::new(id.clone());
    let mut fields = serde_json::Map::new();
    fields.insert("note_id".into(), id.into());
    fields.insert("note_text".into(), "Hello LastDB".into());
    let create = WriteCreate::new(schema.clone(), key.clone(), FieldValues(fields));
    let write = WriteRequest::new(vec![WriteItem::Create(create)]);
    if !matches!(
        client.write(&write, &CallOptions::NONE)?,
        WriteReply::Applied(_)
    ) {
        return Err("expected the local write to apply".into());
    }

    let mut page = ReadKeyList::new(schema.clone());
    page.limit = Some(10);
    let read = ReadRequest::new(vec![
        ReadItem::ByKey(ReadByKey::new(schema, key)),
        ReadItem::KeyList(page),
    ]);
    let reply = client.read(&read, &CallOptions::NONE)?;
    for result in &reply.results {
        if let ReadResult::Error(reply) = result {
            return Err(format!("{:?} {}", reply.error.code, reply.error.message).into());
        }
    }
    let [ReadResult::Records(records), ReadResult::Keys(keys)] = reply.results.as_slice() else {
        return Err("expected a record page and a key page".into());
    };
    let note = records.records.first().ok_or("note not found")?;
    let text = note
        .record
        .0
        .get("note_text")
        .and_then(serde_json::Value::as_str)
        .ok_or("missing note_text")?;
    println!("{text}");
    println!("First page of keys: {:?}", keys.keys);
    Ok(())
}
```

Build the binary, then run it through the app launcher from `notes-demo`.

```sh
cargo build --manifest-path notes-rust/Cargo.toml
lastdb dev exec --as-app notes-demo owner -- ./notes-rust/target/debug/notes-rust rust-example
```

The program prints `Hello LastDB` and the first page of primary keys. Use
a new ID in place of `rust-example` each time because `Create` requires
an unused key. To read another page, pass the returned `next_cursor` as
the next key list's `cursor`. See the [app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md#read)
for the request and response shapes. Run `lastdb dev down` when done.

## Request options and child sockets

A route that reads `Idempotency-Key` takes it in `CallOptions { idempotency_key: Some(..), ..CallOptions::NONE }`.

When an app granted the `app_bind` extension binds a capability socket for a
registered child app (`Client::app_bind`), pass `with_app_id` (either the child
app's ID or `""` to omit `X-LastDB-App` and use the bound socket's grant) if
the calling process inherited `LASTDB_APP` from the parent app:

```rust
let bound = client.app_bind(
    &lastdb_app_client::AppBindExtensionRequest {
        app: "child-app".into(),
        ..Default::default()
    },
    &lastdb_app_client::CallOptions::NONE,
)?;
let child = lastdb_app_client::AppClient::at(std::path::Path::new(&bound.socket), "child-worker")
    .with_app_id("");
```

`X-LastDB-App` is the client's app id: `LASTDB_APP`, or `with_app_id`. A client with none
sends no `X-LastDB-App`; `client_name` is always sent as `X-LastDB-Client`.

Your app's manifest declares which schemas and extensions it can use. See the
[SDK API documentation](https://docs.rs/lastdb_app_client) for more examples,
and the [manifest example](https://github.com/EdgeVector/lastdb/blob/main/examples/app-manifest.example.json)
for how to declare the app's access.

Licensed under Apache-2.0.
