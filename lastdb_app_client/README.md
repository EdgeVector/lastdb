# lastdb_app_client

The blocking Rust SDK for the [LastDB app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md).
It reads and writes records, binds app capability sockets, follows changes,
operates on named databases, and executes app-scoped mailbox actions through the
LastDB app socket.

The client is generated from the contract at build time. `build.rs` reads the two OpenAPI
documents of the [`lastdb_api`](https://docs.rs/lastdb_api) contract crate and writes
`$OUT_DIR/generated.rs`: one method for each route of the app socket and the owner socket, and one
for each action of `/v1/x/databases` and `/v1/x/mailbox` (`databases_create_action`,
`mailbox_sign_action`, ...). The TypeScript SDK `@lastdb/app-sdk` has the same methods. The only
hand-written code is `src/http.rs`, which moves the bytes of one request over the socket.

The generated client is not committed. Inside the LastDB workspace `build.rs` reads
`contracts/snapshots/lastdb-app-api.openapi.json` and `lastdb-owner-api.openapi.json`. A
packaged crate has no workspace, so before `cargo package` or `cargo publish`
`scripts/release/sdk_contract_copy.sh` copies both files into `lastdb_app_client/contract/`
(ignored by Git, included in the package), and the command takes `--allow-dirty`, because
Cargo counts an ignored file in the package as a change.

The generator (`build/*.rs`) needs only `serde_json`; it runs no other program.

Every request and reply is a type of `lastdb_api`, re-exported at the crate root and as
`lastdb_app_client::lastdb_api`. Every method sends the headers its route declares, returns a
refusal as `Error::Api` with its `ErrorCode`, sends a retryable refusal (`RETRYABLE_CODES`) again
after `Retry-After` (`Retry`), and splits a read list over 64 items or a write list over 1024
into several calls. A split list is not atomic: `Error::Split` counts the items committed before
the part that failed. After a read reply, `read` sends again only the items whose result is an
`ErrorEnvelope` with a retryable code (`key_filling`, `busy`, ...), in order, with the same
`Retry` policy, and puts each new result in the item's place; after the last run the refusal
stays in the reply.

The node and the client speak one `API_VERSION`: `Client::check_version` refuses
any other. An app declares `"app_api_version": 2` (`APP_API_VERSION`) in
`lastdb-app.json`; a node binds no app that declares another version.

Add a released version to your Cargo dependencies and commit the app's
`Cargo.lock`. LastDB's app launcher and `lastdb dev exec --as-app` supply
`LASTDB_APP` and `LASTDB_SOCKET_PATH` to the process. Without
`LASTDB_SOCKET_PATH`, the client uses `<LASTDB_HOME or ~/.lastdb>/owner.sock`.

## Write and read a record

This example uses the hash-key schema `notes-demo/Note` from the
[app developer guide](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md).
Start the guide's dev session and install its manifest on the owner node.
In a Rust binary package named `notes-rust` in that app directory, add
the matching `lastdb_app_client` release and `serde_json` to `Cargo.toml`,
and save this as `src/main.rs`.

```rust
use lastdb_app_client::lastdb_api::write::OpCreate;
use lastdb_app_client::lastdb_api::{
    FieldValues, KeyInput, OnlyTrue, ReadByKey, ReadItem, ReadKeyList, ReadRequest, ReadResult,
    SchemaName, WriteCreate, WriteItem, WriteReply, WriteRequest,
};
use lastdb_app_client::{CallOptions, Client};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // "notes-rust" names the client (X-LastDB-Client), not the app.
    // --as-app notes-demo sets LASTDB_APP (X-LastDB-App) and LASTDB_SOCKET_PATH.
    let client = Client::connect("notes-rust")?;
    let schema = SchemaName("notes-demo/Note".into());
    let id = std::env::args().nth(1).ok_or("supply an unused note ID")?;
    let key = KeyInput {
        hash: id.clone(),
        range: None,
    };
    let mut fields = serde_json::Map::new();
    fields.insert("note_id".into(), id.into());
    fields.insert("note_text".into(), "Hello LastDB".into());
    let record = FieldValues(fields);
    let write = client.write(
        &WriteRequest {
            mutations: vec![WriteItem::Create(WriteCreate {
                database: None,
                schema: schema.clone(),
                op: OpCreate,
                key: key.clone(),
                record,
                file: None,
                inline_file: None,
            })],
        },
        &CallOptions::NONE,
    )?;
    if !matches!(write, WriteReply::Applied(_)) {
        return Err("write is pending; retry the read when it is applied".into());
    }

    let reply = client.read(
        &ReadRequest {
            reads: vec![
                ReadItem::ByKey(ReadByKey {
                    database: None,
                    schema: schema.clone(),
                    key,
                    via: None,
                    limit: None,
                    cursor: None,
                    keys_only: None,
                    file: None,
                    file_dir: None,
                }),
                ReadItem::KeyList(ReadKeyList {
                    database: None,
                    schema,
                    keys_only: OnlyTrue,
                    limit: Some(10),
                    cursor: None,
                }),
            ],
        },
        &CallOptions::NONE,
    )?;
    let [ReadResult::Records(records), ReadResult::Keys(keys)] = reply.results.as_slice() else {
        if let Some(error) = reply.results.iter().find_map(|result| match result {
            ReadResult::Error(reply) => Some(&reply.error),
            _ => None,
        }) {
            return Err(format!("{:?}: {}", error.code, error.message).into());
        }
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

From the app directory, build and run the binary as the installed app:

```sh
cargo build
lastdb dev exec --as-app notes-demo owner -- ./target/debug/notes-rust rust-example
```

The program prints `Hello LastDB` and the first page of primary keys.
Pass an unused note ID on each run: `Create` does not replace a record.
For another page, pass `ReadKeysPage::next_cursor` as the next key-list
item's `cursor`. See the [app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md#read)
for the request and response shapes.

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
let child = lastdb_app_client::Client::at(std::path::Path::new(&bound.socket), "child-worker")
    .with_app_id("");
```

`X-LastDB-App` is the client's app id: `LASTDB_APP`, or `with_app_id`. A client with none
sends no `X-LastDB-App`; `client_name` is always sent as `X-LastDB-Client`.

Your app's manifest declares which schemas and extensions it can use. See the
[SDK API documentation](https://docs.rs/lastdb_app_client) for more examples,
and the [manifest example](https://github.com/EdgeVector/lastdb/blob/main/examples/app-manifest.example.json)
for how to declare the app's access.

Licensed under Apache-2.0.
