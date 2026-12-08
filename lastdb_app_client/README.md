# lastdb_app_client

The blocking Rust SDK for the [LastDB app API](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md).
It reads and writes records, binds app capability sockets, follows changes,
operates on named databases, and executes app-scoped mailbox actions through the
LastDB app socket.

Add a released version to your Cargo dependencies and commit the app's
`Cargo.lock`. LastDB's app launcher and `lastdb dev exec --as-app` supply
`LASTDB_APP` and `LASTDB_SOCKET_PATH` to the process. Connect with your app's
registered ID.

```rust
let client = lastdb_app_client::Client::connect("my-app")?;
```

When an app granted the `app_bind` extension binds a capability socket for a
registered child app (`Client::app_bind`), pass `with_app_id` (either the child
app's ID or `""` to omit `X-LastDB-App` and use the bound socket's grant) if
the calling process inherited `LASTDB_APP` from the parent app:

```rust
let bound = client.app_bind(&lastdb_app_client::AppBind::new("child-app"))?;
let child = lastdb_app_client::Client::at(std::path::Path::new(&bound.socket), "child-worker")
    .with_app_id("");
```

In a fresh worker process where `LASTDB_APP` is unset, `Client::at(&bound_sock, "child-worker")`
automatically omits `X-LastDB-App` on bound capability sockets while still
sending `client_name` as `X-LastDB-Client` (falling back to `client_name` as
`X-LastDB-App` only on shared `apps.sock`).

Your app's manifest declares which schemas and extensions it can use. See the
[SDK API documentation](https://docs.rs/lastdb_app_client) for read and write
examples, and the [manifest example](https://github.com/EdgeVector/lastdb/blob/main/examples/app-manifest.example.json)
for how to declare the app's access.

Licensed under Apache-2.0.
