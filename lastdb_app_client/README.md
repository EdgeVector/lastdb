# lastdb_app_client

The blocking Rust SDK for the [LastDB app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md).
It reads and writes records, binds app capability sockets, follows changes,
operates on named databases, and executes app-scoped mailbox actions through the
LastDB app socket.

This crate defines no wire type. Every request, reply and error is a type of the
[`lastdb_api`](https://docs.rs/lastdb_api) contract crate, which it re-exports as
`lastdb_app_client::lastdb_api` (and, for the everyday types, at the crate root).
Every call goes through a route marker of `lastdb_api::route` (`ReadRoute`,
`WriteRoute`, `ChangesRoute`, ...). Every refusal, at every HTTP status, is the
contract's `ErrorEnvelope`, surfaced as `Error::Api` or `Error::Conflict` with a
closed `ErrorCode`.

The node and the client speak one `API_VERSION`: `Client::check_version` refuses
any other. An app declares `"app_api_version": 2` (`APP_API_VERSION`) in
`lastdb-app.json`; a node binds no app that declares another version.

Add a released version to your Cargo dependencies and commit the app's
`Cargo.lock`. LastDB's app launcher and `lastdb dev exec --as-app` supply
`LASTDB_APP` and `LASTDB_SOCKET_PATH` to the process. Without
`LASTDB_SOCKET_PATH`, the client uses `<LASTDB_HOME or ~/.lastdb>/owner.sock`.

```rust
use lastdb_app_client::{items, Client, FieldValues, ReadItem, ReadResultExt, WriteItem};

let client = Client::connect("my-app")?;
let record = FieldValues(serde_json::from_str(r#"{"text":"hi"}"#)?);
client.write(
    &[WriteItem::Create(items::create("my/Note", items::key("n1"), record))],
    None,
)?;
let page = client
    .read(&[ReadItem::ByKey(items::by_key("my/Note", items::key("n1")))])?
    .remove(0)
    .into_records()?;
```

`items` builds read and write items with every option left out; set an option
with struct update syntax (`ReadByRange { via: Some("state".into()), ..items::by_range(..) }`).

Databases and mailbox actions are the contract's action structs. `Client::databases`
and `Client::mailbox` send one and return the reply type the contract gives that
action; named helpers such as `Client::list_databases`, `Client::list_schemas` and
`Client::grant_member` send one action each.

When an app granted the `app_bind` extension binds a capability socket for a
registered child app (`Client::app_bind`), pass `with_app_id` (either the child
app's ID or `""` to omit `X-LastDB-App` and use the bound socket's grant) if
the calling process inherited `LASTDB_APP` from the parent app:

```rust
let bound = client.app_bind(&lastdb_app_client::AppBindExtensionRequest {
    app: "child-app".into(),
    ..Default::default()
})?;
let child = lastdb_app_client::Client::at(std::path::Path::new(&bound.socket), "child-worker")
    .with_app_id("");
```

In a fresh worker process where `LASTDB_APP` is unset, `Client::at(&bound_sock, "child-worker")`
omits `X-LastDB-App` on bound capability sockets while still sending
`client_name` as `X-LastDB-Client` (on the shared `apps.sock` it sends
`client_name` as `X-LastDB-App` too).

Your app's manifest declares which schemas and extensions it can use. See the
[SDK API documentation](https://docs.rs/lastdb_app_client) for more examples,
and the [manifest example](https://github.com/EdgeVector/lastdb/blob/main/examples/app-manifest.example.json)
for how to declare the app's access.

Licensed under Apache-2.0.
