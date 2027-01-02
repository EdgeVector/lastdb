# The app API: one read, one write

The wire contract is Rust code in [`contracts/lastdb_api/`](../contracts/lastdb_api/).
Every request, every reply and every error of every route is a type of that crate,
and the `ROUTES` table in `contracts/lastdb_api/src/route.rs` names the method,
path, request type and reply type of each route. CI generates two OpenAPI 3.1
documents from it and keeps them byte for byte in
[`contracts/snapshots/lastdb-app-api.openapi.json`](../contracts/snapshots/lastdb-app-api.openapi.json)
(the app routes) and
[`contracts/snapshots/lastdb-owner-api.openapi.json`](../contracts/snapshots/lastdb-owner-api.openapi.json)
(the owner routes). This page explains the behavior behind those types. Where it
and the code differ, the code wins.

Requests are strict and replies are open:

- A request object is closed. A request with a member the type does not name is
  refused with `400 unknown_fields`.
- A reply object is open (`additionalProperties: true`). A newer node may add a
  member; a client ignores a member it does not know. A type that both a request
  and a reply carry (a schema declaration, a role) is open.
- An enum marked `x-lastdb-open` may gain values. A client reads a value it does
  not know as `unknown` (Rust `Unknown`), and a node refuses `unknown` in a
  request. Error codes and extensions are open enums.
- The Rust contract types are `#[non_exhaustive]`: build one with its `new`
  constructor and set the optional fields, and give every `match` a `_` arm.
  The SDKs have their own semver; see [Release the app SDKs](runbooks/app-sdk-release.md).
- Every refusal, at every status, is the one error envelope
  (see [Errors](#errors)).
- The node, the CLI and the Rust client use the contract types and nothing else.
  `scripts/lints/contract_use.py` refuses untyped JSON in their request and reply
  code, and the app contract checks in CI validate every request and every reply
  they send against the generated documents.

Clients check every batch response before joining parts or retrying individual
items. Each read has one result. An applied write has one revision per mutation,
and its `written` count agrees with both lists. A pending proposal has its own
reply type. For database and mailbox calls the request action determines the
reply type, even when two actions return the same JSON fields.

Versions:

| Constant | Value | Meaning |
|---|---|---|
| `API_VERSION` | 2 | The version of the owner socket and the CLI of one LastDB build. The `lastdb` CLI and the daemon are one build and agree on it. Rust and TypeScript owner clients check it before administrative calls. |
| `APP_API_VERSION` | 6 | The version of the app contract (`/app/v6/read`, `/app/v6/write`, the extension mechanism). An app declares it as `app_api_version` in `lastdb-app.json`; a node registers no app that declares another version. It is the only version an app client checks. |

App API 6 and owner API 2 are one pre-freeze batch: every change before the contract
freeze raises each version once, not once per change. The batch makes replies
open, gives the error envelope one `retryable` and `retry_after_ms` with a `kind`-tagged
detail, and holds the other pre-freeze changes listed in this document. A route path
carries its version: `/app/v6/...` on the app socket and `/api/v2/...` on the owner socket.
Read `GET /app/v6/version` and compare `app_api_version` before sending operations. Use
the matching SDK and manifest version together. Clients built for earlier nodes keep their
matching SDK until they move. Until move day the node also answers the unversioned paths
(`/app/<route>`, `/api/<route>`, `/health`) as aliases of the current ones
(`contracts/lastdb_api/src/route/aliases.rs`); a path that names an older version is not
an alias. The relay serves multiple protocols concurrently and retains
its versioned paths.

Both version constants live in `contracts/lastdb_api/src/version.rs`. There is no supported range
and no minimum. Within one `APP_API_VERSION` what exists in the app document never
changes; a new route, action or type is an addition (see
[Versions and listings](#versions-and-listings)).

The app API is the interface for apps installed through the app registry. It has
two core routes (`/app/v6/read` and `/app/v6/write`) plus `transfers` for
attached-file progress, and the `app_bind`, `changes`, `databases`, and `mailbox`
extensions. Each core list route takes a list; one item is a list of one. The
owner socket also serves databases, sharing, status, the schema catalog, and
admin. Record reads and writes go through the two core routes and no other call.

## Routes

The tables are the `ROUTES` table of the contract crate. A path segment in braces
is a path parameter: `{database}` is a database id or name, `{name}` a schema
name.

App routes, served on the owner socket and on every app socket:

| Method | Path | Request | Reply | Purpose |
|---|---|---|---|---|
| GET | `/app/v6/version` | none | `AppVersionReply` | The app API version, the node key, the build and the extensions. |
| POST | `/app/v6/read` | `ReadRequest` | `ReadReply` | Read records or keys. Each item returns its own result or its own error. |
| POST | `/app/v6/write` | `WriteRequest` | `WriteReply` (200: `WriteResult`, 202: `WritePending`) | Apply conditional mutations (200, applied), or propose one (202, pending). |
| POST | `/app/v6/x/app_bind` | `AppBindExtensionRequest` | `AppBindExtensionReply` | Bind a capability socket for an already-registered app. Requires the app_bind extension. |
| POST | `/app/v6/x/changes` | `ChangesRequest` | `ChangesReply` | Read the numbered list of changed record keys. |
| POST | `/app/v6/x/databases` | `DatabasesRequest` | `DatabasesReply` | Database administration and schema metadata, one action per call. |
| POST | `/app/v6/x/mailbox` | `MailboxRequest` | `MailboxReply` | App-scoped signatures, sealed opaque objects and mailbox transport. Requires the mailbox extension. |
| POST | `/app/v6/transfers` | `TransfersProgressRequest` | `TransfersProgressReply` | List active attached-file transfers by content SHA-256, with byte and chunk progress. |
| GET | `/app/v6/features` | none | `AppFeaturesReply` | List app operation IDs supported by this node. |

Every app route uses the same `ErrorEnvelope` for refusals. This release sends
400, 403, 404, 409, 413, 500, 503 or 507.

Owner routes, served on the owner socket only (`owner.sock` in the node home):

| Method | Path | Request | Reply | Purpose |
|---|---|---|---|---|
| GET | `/api/v2/health` | none | `HealthOkReply` | Liveness and protocol version probe. |
| GET | `/api/v2/version` | none | `VersionReply` | Protocol version, build, and extensions. An app socket does not serve it. |
| POST | `/api/v2/apps/bind` | `AppBindRequest` | `AppBindReply` | Bind an installed app socket to a target database. |
| POST | `/api/v2/apps/register` | `AppRegisterRequest` | `AppRegisterReply` | Register an installed app grant. |
| POST | `/api/v2/apps/unregister` | `AppUnregisterRequest` | `AppUnregisterReply` | Remove an installed app grant. |
| GET | `/api/v2/status` | none | `StatusReply` | Node build, worker pools, cloud sync, spool, commit log, and databases. |
| GET | `/api/v2/ops` | none | `CliOpsJson` | Live request, schema, and write-phase counters. |
| POST | `/api/v2/cloud/wake` | none | `CloudWakeReply` | Wake the background relay sync loop. |
| GET | `/api/v2/backup/snapshot` | query `BackupSnapshotQuery` | `BackupSnapshotGetReply` | Poll a requested snapshot or reclaim sweep. |
| POST | `/api/v2/backup/snapshot` | `BackupSnapshotRequest` | `BackupSnapshotPostReply` | Request a snapshot or relay blob reclaim sweep. |
| GET | `/api/v2/system/identity` | none | `IdentityReply` | Node public key and user hash. |
| GET | `/api/v2/system/boot` | none | `BootReply` | Daemon process id, boot timestamp, and build. |
| POST | `/api/v2/system/prepare-stop` | `PrepareStopRequest` (optional) | `PrepareStopReply` | Hold new writes and flush the spool to the relay before a daemon stop. |
| POST | `/api/v2/system/prepare-stop/cancel` | none | `PrepareStopCancelReply` | Cancel an active prepare-stop write hold. |
| GET | `/api/v2/databases` | none | `DatabasesListReply` | List registered databases on this node. |
| POST | `/api/v2/databases` | `CreateDatabaseRequest` | `DatabasesDatabaseReply` | Create or join an owned database. |
| POST | `/api/v2/databases/accept` | `AcceptDatabaseLinkRequest` | `DatabasesDatabaseReply` | Accept a share link and register the database. |
| GET | `/api/v2/schemas` | query `ListSchemasQuery` | `SchemasListReply` | List loaded schemas. |
| GET | `/api/v2/schema/{name}` | query `DatabaseScopeQuery` | `SchemaDetailReply` | Read one schema and its alternate-key fill states. |
| POST | `/api/v2/apps/declare-schema` | `AppDeclareSchemaRequest` | `AppDeclareSchemaReply` | Declare an app-owned schema. |
| POST | `/api/v2/schemas/seed-system` | `SeedSystemSchemaRequest` | `SeedSystemSchemaReply` | Seed a system schema. |
| POST | `/api/v2/schemas/drop` | `DropSchemaRequest` | `DropSchemaReply` | Drop a schema or all schemas owned by an app. |
| POST | `/api/v2/admin/shed` | `DatabaseScopeRequest` (optional) | `AdminShedReply` | Run immediate retention shedding. |
| GET | `/api/v2/db/schemas` | query `DatabaseScopeQuery` | `DbSchemasReply` | Report physical schema storage statistics. |
| POST | `/api/v2/db/flush` | `DatabaseScopeRequest` (optional) | `DbFlushReply` | Flush pending native storage writes to disk. |
| GET | `/api/v2/db/cleanup` | query `DatabaseScopeQuery` | `DbCleanupReply` | Read native disk cleanup status. |
| POST | `/api/v2/db/cleanup` | `DbCleanupRequest` (optional) | `DbCleanupReply` | Trigger native disk cleanup. |
| GET | `/api/v2/db/storage` | query `DatabaseScopeQuery` | `DbStorageReply` | Read native disk pack status. |
| POST | `/api/v2/db/storage` | `DbStorageRequest` (optional) | `DbStorageReply` | Read native disk pack status with optional timing diagnostics. |
| GET | `/api/v2/db/delete-ledger` | query `DeleteLedgerQuery` | `DbDeleteLedgerReply` | List recent record delete tombstones. |
| POST | `/api/v2/db/schema-retention` | `DbSchemaRetentionRequest` | `DbSchemaRetentionReply` | Inspect or update schema TTL retention policy. |
| POST | `/api/v2/db/alternate-keys` | `DbAlternateKeysRequest` | `DbAlternateKeysReply` | Check or rebuild alternate-key rows. |

The schema and store routes (`/api/v2/schemas`, `/api/v2/schema/{name}`,
`/api/v2/apps/declare-schema`, `/api/v2/schemas/seed-system`, `/api/v2/schemas/drop`,
`/api/v2/admin/shed` and `/api/v2/db/*`) address a database as the app API does: a POST takes an
optional `database` member in its body, and a GET an optional `database` query parameter
(`GET /api/v2/schemas?database=work`). The value is a database id or name. Omit it for the
default database. A value that is not a database identifier is `invalid_request`; an unknown
one is `not_found`. A declaration, seed or drop on a named database is refused where this
node's key may not change the schemas of that database, as the `declare_schema` action is.

## Sockets

| Socket | File | Serves |
|---|---|---|
| Owner socket | `owner.sock` in the node home | Every route in [Routes](#routes) |
| Per-app capability socket | `/tmp/lastdb-app-<uuid>/<N>` | The app routes, bound to one registered app grant (and an optional database) |
| Shared app socket | `apps.sock` in the node home | The app routes only, to a registered app named by `X-LastDB-App` |

Every request sends `X-LastDB-Client: <name>`. [The app socket](#the-app-socket)
describes grants and limits.

## Launch an app on a database

An installed app keeps using its standard Unix-socket interface. On an ordinary
launch, the launcher asks `POST /api/v2/apps/bind` on `owner.sock` for a per-app
capability socket outside the home (`/tmp/lastdb-app-<uuid>/<N>`), or sets
`LASTDB_SOCKET_PATH` to `<LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock` when
`lastdbd` is unavailable or the app is unbound (never falling back to
`<home>/apps.sock`). On macOS, launches always run inside `sandbox-exec`, which
denies `<home>`. To bind the launch to a particular database, pass its name or
stable ID with `--db`:

```sh
lastdb --db work app prepare brain
lastdb --db work app run brain brain get project-note
```

The prepare command places the installed app's declared schemas in the
selected database using the same rules as app installation.

With `--db work`, the launcher sends an `AppBindRequest` with `app` and
`database` to `POST /api/v2/apps/bind` and gets an `AppBindReply` with `socket` and
`data_dir`. LastDB binds the capability socket to the registered app and the
database's ID. The launcher supplies the socket and its persistent
database-specific data directory through `LASTDB_SOCKET_PATH` and
`LASTDB_APP_DATA`. `LASTDB_HOME` names the selected node home for managed child
launches; it grants no owner access.

On a database-bound socket, a missing database means the bound database, and an
explicit selector must resolve to that same ID. The app's schema and extension
grants and the node's rights to the database still apply. Database listing shows
that database only and marks it as the socket's default. Creating or accepting
another database requires an unbound app socket. A daemon restart closes bound
sockets; relaunch the app to bind a fresh socket with the same data files.

## Read

`POST /app/v6/read` takes a `ReadRequest`: `reads`, a list of 1 to 64 `ReadItem`s.
A read item is one of three closed forms, named by its required `kind`:

| `kind` | Type | Reads |
|---|---|---|
| `key` | `ReadByKey` | One key: `key`, a `KeyInput` (`hash`, and `range` when the schema has one) |
| `range` | `ReadByRange` | A range under one hash: `range`, a `Range` |
| `key_list` | `ReadKeyList` | The schema's primary keys |

<!-- contract: ReadRequest -->
```json
{
  "reads": [
    { "kind": "key", "schema": "notes/Note", "key": { "hash": "n1" } },
    { "kind": "range", "schema": "notes/Tag", "range": { "kind": "all", "hash": "work" }, "limit": 100, "keys_only": true },
    { "kind": "range", "schema": "notes/Note", "via": "by_author", "range": { "kind": "all", "hash": "ana" } },
    { "kind": "key", "database": "work", "schema": "notes/Note", "key": { "hash": "n1" } },
    { "kind": "key_list", "schema": "notes/Note", "limit": 100 }
  ]
}
```

The reply is a `ReadReply`: `results`, one `ReadResult` per read, in order. A
result is a `ReadRecordsPage` (`kind` `records`), a `ReadKeysPage` (`kind`
`keys`), or an `ErrorEnvelope` (`kind` `error`) for that one read. The status of the reply is 200 when the request itself is valid.

<!-- contract: ReadReply -->
```json
{
  "results": [
    {
      "kind": "records",
      "records": [
        {
          "key": { "hash": "n1", "range": null },
          "revision": "9c2e41ab",
          "created_by": "ab12cd34",
          "updated_by": "ab12cd34",
          "record": { "title": "Plan", "author": "ana" },
          "file": null,
          "inline_file": null
        }
      ],
      "next_cursor": null
    },
    { "kind": "keys", "keys": [ { "hash": "work", "range": "2026-11-16" } ], "next_cursor": "b3f1" },
    { "kind": "records", "records": [], "next_cursor": null },
    { "kind": "error", "error": { "code": "not_found", "message": "database is not registered on this node", "retryable": false } },
    { "kind": "keys", "keys": [ { "hash": "n1", "range": null } ], "next_cursor": "7a09" }
  ]
}
```

`Range` is one of these closed forms, named by its required `kind`:

| `kind` | Type | Members | Records |
|---|---|---|---|
| `all` | `RangeAll` | `hash` | Every record under the hash |
| `prefix` | `RangePrefix` | `hash`, `prefix` | Ranges that start with the prefix string |
| `bounds` | `RangeBounds` | `hash`, `start`, `end` | Ranges from `start` (included) up to `end` (not included). Every form with a start and an end uses this one convention |
| `sorted` | `RangeSorted` | none | Every record, in the order of a `sorted` field (with `via`) |
| `field_prefix` | `RangeFieldPrefix` | `prefix`, optional `hash` | Typed values (`OrderValue` list) that start with the prefix |
| `field_from` | `RangeFieldFrom` | `start`, optional `end`, optional `hash` | Typed values from `start` |
| `field_until` | `RangeFieldUntil` | `end`, optional `hash` | Typed values up to `end` |

The typed forms apply to a read through a field marked as an alternate key with
`order_by` or as `sorted` (see
[A field marked as an alternate key](#a-field-marked-as-an-alternate-key)).

- `via` names a field the schema marks as an alternate key or as sorted. LastDB
  computes those entries; the read gives typed values. The reply holds the
  primary keys. A name that is not a marked field is refused as an undeclared
  key.
- `limit` bounds a page. `next_cursor` is an opaque string or null on the last
  page; send it back as `cursor`.
- `keys_only` returns keys without records. There is no filter on a field value.
- A `ReadKeyList` lists the primary keys of the schema's records. A page holds
  100 keys unless `limit` says otherwise, and at most 1000. Follow `next_cursor`
  until it is null. The form has no `via`, `file`, or `file_dir`. An app that
  keeps something derived from a schema uses it to build and to rebuild.
- `database` selects a database. Omit it to use the default of this socket.
- A received database uses the same request and the same reply as an owned
  database: a keyed read, a range, `keys_only`, paging, and `via`. The node reads
  the receiver store. A received database is readable once its signed log has
  materialized into the receiver store. If the receiver store cannot be opened,
  the message is `database store is unavailable`.
- An unknown identifier is `not_found` with the message
  `database is not registered on this node`. A bad identifier is
  `invalid_request` with the message `invalid database identifier`.
- On the app socket the schema must be in the app's `access.read`, or the app
  must have `"*"`.
- Each valid read gets its own result or error, in order. A malformed item
  rejects the whole request with HTTP 400. When the list can be parsed,
  `index` gives the zero-based position of the first malformed item. A missing
  or unknown read kind gives `invalid_request`. An unknown field gives
  `unknown_fields`. Errors in the request as a whole have no item index.

A record carries its `revision` beside its key. It also carries `created_by` and
`updated_by` when the record has them: each is the lowercase hex node key of a
writer. The node omits a member when the record has no value for it; it does not
send null. `created_by` is set only when the write creates the record. A replace
keeps the previous `created_by`. `updated_by` is the writer of this revision. A
write that names `created_by` or `updated_by` inside `record` is refused.

## Write

The `update` helper sends a standard `replace` with the original revision.
The three operations below remain the same.

`POST /app/v6/write` takes a `WriteRequest`: an optional `database` (omitted: the database the
call runs in) and `mutations`, a list of 1 to 1024 `WriteItem`s, all in that one database. An SDK
refuses a longer list before it sends anything. A write item is tagged by `op`:

| `op` | Type | Members | Condition |
|---|---|---|---|
| `create` | `WriteCreate` | `schema`, `key`, `record`, optional `file`, `inline_file` | No record holds the key |
| `replace` | `WriteReplace` | `schema`, `key`, `record`, `revision`, optional `file` (a `FileLink` or null), `inline_file` | The record is still at `revision` |
| `delete` | `WriteDelete` | `schema`, `key`, `revision` | The record is still at `revision` |

<!-- contract: WriteRequest -->
```json
{
  "mutations": [
    { "schema": "notes/Note", "op": "create", "key": { "hash": "n4" }, "record": { "title": "New" } },
    { "schema": "notes/Note", "op": "replace", "key": { "hash": "n1" }, "revision": "9c2e41ab", "record": { "title": "Plan", "author": "ana" } },
    { "schema": "notes/Tag", "op": "delete", "key": { "hash": "work", "range": "2026-11-16" }, "revision": "41ab9c2e" }
  ]
}
```

A key that may write directly commits the list and answers 200 with a
`WriteResult`:

<!-- contract: WriteResult -->
```json
{ "status": "applied", "written": 3, "revisions": ["77d0", "a3f1", "c09e"] }
```

A key that may only propose answers 202 with a `WritePending`:

<!-- contract: WritePending -->
```json
{ "status": "pending", "mutation_id": "0b6f5a0e-7f43-4c1e-9d8a-2c7d4e9b1f00", "submission_seq": 12 }
```

Each node checks the write against its local copy. Two disconnected nodes can
both accept edits to the same record. When they reconnect, sync picks one
winning set of record fields. Edits to different fields can still overwrite
each other.

- `create` carries the record and no revision. `replace` carries the complete
  record and the revision the caller read. `delete` carries no record.
- A mutation whose condition does not hold refuses the whole list with
  `409 conflict`. `index` is the zero-based position of the first mutation whose
  condition failed. `reason` is `exists` when a `create` finds a record at the
  key, `absent` when a `replace` or a `delete` finds no record, or `revision`
  when the record is at another revision. The caller reads again and decides.

<!-- contract: ErrorEnvelope -->
```json
{ "kind": "error", "error": { "code": "conflict", "message": "mutation 1: the record is at another revision", "retryable": false, "index": 1, "reason": "revision" } }
```

- `key` is the address of the record. It is separate from the record body:
  LastDB does not compare `key.hash` or `key.range` with any field in `record`,
  and a schema names no key fields.
- A field marked as an alternate key or as sorted takes nothing: LastDB computes
  its entries from the record, in the transaction of the write. A delete needs
  only the primary key.
- The list commits all or nothing. Every mutation in one list names the same
  database. Omit `database` to use the default database of the socket.
- The write call is the same for every database. The node asks what the grants
  of the database let its own key do, and takes the first that applies:
  - A key that may write directly commits the list: 200, `WriteResult`. That is
    every database this node made, and any shared database where this node holds
    a `write` grant.
  - A key that may only propose (a member with `submit`) signs the write as a
    proposal and writes no record: 202, `WritePending`. A write that waits is one
    mutation with no file; a list of two or more is 400, and so is a file. The
    device runs the record rule first, so a change the owner would not accept is
    refused at once (`not_record_creator`, `expected_state_mismatch`) and nothing
    is signed. An `Idempotency-Key` header (a lowercase hyphenated UUID) names the
    proposal, so a retry signs once; without it the node makes the id. The
    `write_status` action says what became of it.
  - A key that may do neither (a member with `read`) is refused: 403
    `permission_denied`, message
    `this node holds no permission to write in this database`.
- The reply comes after the write is on disk. `revisions` holds the new revision
  of each record, in order.

## Files

A record `file` is a path in and a path out: no large file bytes pass through the
app API. A `FileLink` names `path`, and optionally `name` and `media_type`.

<!-- contract: WriteCreate -->
```json
{
  "schema": "notes/Note",
  "op": "create",
  "key": { "hash": "n5" },
  "record": { "title": "Whiteboard" },
  "file": { "path": "/Users/me/Pictures/whiteboard.jpg", "name": "whiteboard.jpg", "media_type": "image/jpeg" }
}
```

- A `create` or a `replace` can carry a `file` with the absolute path of a file
  the caller can read. LastDB keeps the link to the original on this device.
  With cloud sync enabled, LastDB uploads the encrypted file to B2 with the
  write. The original stays in place. A restored device starts with the
  reference and fetches the file on request.
- `inline_file` takes the same `FileLink` for a second, independent attachment of
  at most 64 KiB. The node reads those bytes into the record; every read that is
  not `keys_only` returns them in `inline_file.data` (standard base64).
- A `replace` that omits `file` keeps the record's file. A `replace` whose `file`
  is null clears it. The node frees the bytes when no record names them. The same
  holds for `inline_file`. A `delete` carries neither.
- A path inside the LastDB home is refused, through any symlink. Every file that
  cannot be linked gets the same answer.
- A record file holds at most 33,554,403 bytes (32 MiB less 29 bytes of
  sealing). A larger file is refused with a 400 that states the file's size and
  the limit.
- Every record in a read reply has `file`: null, or a `FileInfo` (`name`,
  `media_type`, `size`, `local`, optional `missing`, and `path` when the read set `file`), and
  `inline_file`: null, or an `InlineFileInfo` (`name`, `media_type`, `size`,
  `blob_id` (the SHA-256 of the bytes), `data`).
- `local` is the path on this device when this device holds the file as a
  reference and a regular file of the recorded size is still there. It is null
  when that original is gone or has another size, and when the file is not on
  this device.
- A read item with `"file": true` also gets `path`. LastDB checks the contents
  before returning a local path. When the original is gone or changed, an app
  with a data folder or an owner supplying `file_dir` can recover a backed-up
  file. LastDB verifies the downloaded file and exports it to that folder.
  It leaves the changed original alone and can reuse a verified export.
  A linked file with no usable original or backup can return `not_found`.
- `"missing": true` means the device taking the snapshot could find this
  version neither on disk nor in cloud backup. The record keeps its file
  information. Another owner device can still read a verified local copy and
  restore the backup on its next snapshot. With no local copy, both `local`
  and the requested `path` are null. An unopened file on a restored device
  does not count as missing.
- For a file LastDB holds as its own bytes, `local` is null until a copy sits in
  a folder this read may use. On the app socket that folder is `<data>/files`
  when the grant names `data`; the node creates `files` as mode 0700 if it is
  missing, and the file name is the content hash. `path` is null when the grant
  has no `data`. On the owner socket `path` is null unless the read names
  `file_dir`.
- `file_dir` is an absolute path of a directory that already exists, is owned by
  the calling user, and is not group or world writable. The node writes the plain
  bytes to `<file_dir>/<content hash>` (mode 0600, through a temporary name and a
  rename, never through a symlink) and returns that path. `file_dir` requires
  `"file": true`. On the app socket `file_dir` is `invalid_request`: the app's
  folder is fixed by its grant.
- A read that does not set `file` to true does not write a file. The reply has no
  `cloud` member.

### Transfer progress

A write or read with a file is still one call. While Direct Sync moves the
attached file on `attachment/*`, an app may poll how far that transfer has
gotten. `GET /app/v6/features` lists `transfersProgress` when the node serves
this route.

<!-- contract: TransfersProgressRequest -->
```json
{}
```

<!-- contract: TransfersProgressReply -->
```json
{
  "transfers": [
    {
      "sha": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "direction": "up",
      "bytes_done": 1048576,
      "bytes_total": 5242880,
      "chunks_done": 1,
      "chunks_total": 4,
      "state": "transferring"
    }
  ]
}
```

- `POST /app/v6/transfers` with `{}` lists every active transfer on this
  node. An optional `sha` (64 lowercase hex content SHA-256 of the plaintext)
  returns only that file.
- Each row is one file. Concurrent transfers of the same content SHA keep
  separate lifecycles internally and collapse to one row here. `direction` is
  `up` or `down`. `bytes_done` / `bytes_total` count sealed attachment bytes on
  the wire. When `LASTDB_FILE_CHUNKS` splits the file, `chunks_done` /
  `chunks_total` count the sealed transfer manifest plus each chunk envelope
  (one download lifecycle across both); otherwise those members are absent.
- `state` is `transferring`, then `complete` or `failed`. Finished rows linger
  briefly so a poll can observe the end; then they disappear. An empty
  `transfers` list means nothing is in flight.
- Progress is process-local. Apps must not read LastDB internals or the retired
  `/relay/v5/blob/*` routes for it.

## The command line

`lastdb read` and `lastdb write` send one contract request and print the
contract reply as it is:

```sh
lastdb read /abs/path/read.json          # a ReadRequest from a file
lastdb write < write.json                # a WriteRequest from stdin
lastdb write -                           # the same
```

- The argument is the absolute path of a JSON file. A relative path is refused.
  Without an argument, or with `-`, the command reads the request from stdin.
- The request is a `ReadRequest` or a `WriteRequest`, exactly as on the wire. The
  command does not add members; a request it cannot parse as the contract type is
  refused before anything is sent.
- `lastdb read` prints the `ReadReply`, item errors included. `lastdb write`
  prints the `WriteResult` or the `WritePending`. A refusal prints the code and
  the message and exits non-zero.
- A `file` in a write names a path; the node does not copy the file.

## Extensions

Read and write are the core. Anything more is an extension that an app asks for
by name.

- An extension has a lowercase name (ASCII letters, digits, and `_`, 1 to 40
  bytes) and no version beside it.
- It is served at `POST /app/v6/x/<name>` with a JSON body whose type is in the
  contract.
- It uses the same error envelope as the core and the same optional `database`
  member.
- A node lists the extensions it has in `extensions` on `GET /app/v6/version`.
  An installer reads that list.
- An extension is a route of the contract. Adding one is an addition: it needs no
  new `APP_API_VERSION`. Changing or removing one needs a higher `APP_API_VERSION`.

### app_bind

An authorized app binds a per-app capability socket (`/tmp/lastdb-app-<uuid>/<N>`)
for an already-registered target app (`app`), optionally scoped to a `database`
and placed under `launcher_dir` (`lastdb-launched-<32hex>` inside `/tmp`).

<!-- contract: AppBindExtensionRequest -->
```json
{ "app": "notes", "database": "work" }
```

<!-- contract: AppBindExtensionReply -->
```json
{ "socket": "/tmp/lastdb-app-5d1e/1", "data_dir": "/Users/me/.local/share/lastdb-apps/notes/data/databases/4f1c" }
```

- Requires the `app_bind` extension on the calling app's grant (otherwise
  `403 permission_denied`).
- `database` is optional; omit it for an unbound socket using the target app's
  default data directory. With it, `data_dir` is that database's own folder,
  `databases/<database id>` inside the target app's data directory.
- `lastdb app run` inside an app that declares `app_bind` also binds the declared
  dependencies of the app it starts, through the same socket and for the same
  database, and names them in `LASTDB_BOUND_APP_SOCKETS`. A dependency's command
  then reaches the database its caller was started on.
- `launcher_dir` is optional; when set it must name an existing private directory
  owned by the calling user under `/tmp`.
- The optional `X-LastDB-Consumer-Pid` header records the consumer process ID, so
  the daemon can clean up the socket after that process exits.

### changes

LastDB keeps one numbered list of changed record keys for each database. An app
that keeps something derived from records remembers the last number it handled
and asks for everything newer.

<!-- contract: ChangesRequest -->
```json
{ "after": 1200, "limit": 500, "schemas": ["brain/Design"], "refresh": true }
```

<!-- contract: ChangesReply -->
```json
{
  "id": "9f3c",
  "head": 1234,
  "through": 1210,
  "gap": false,
  "changes": [
    { "seq": 1201, "schema": "brain/Design", "key": { "hash": "design-x", "range": null }, "deleted": false }
  ]
}
```

- `after` is the last number the app handled. Omit it and the read starts at 0.
  The node keeps the newest 250000 entries. When the head is past that window,
  `after` 0 makes `gap` true and the reply has no entries.
- `limit` is at most 500. Zero reads `head` only.
- `schemas` is optional. Without it the read returns every schema the caller may
  read. An empty schema name is `invalid_request`.
- `refresh` is optional. `true` records foreground demand for a relay refresh in
  the background. The reply still uses the local feed immediately. With Direct
  Sync the node then looks for new entries of that database within about five
  seconds of its last look, however often the app asks. A database that sync
  refused keeps its retry delay. Send `true` only while someone is watching.
- An entry holds no record values. The app reads the changed records through
  `/app/v6/read`.
- The app saves `through` as its new position. When `id` differs from the one it
  saved, or `gap` is true, it rebuilds from key pages.
- The call serves every database of the node. Each store keeps its own numbered
  list, and an entry this node applied from another node's log is in it like one
  it wrote. Omit `database` to use the default database.

### databases

An app lists and creates named databases, places a schema in one, and uses a
whole-database share. The request is a `DatabasesRequest`, tagged by `action`;
each action has its own closed request type and its own reply type
(`DATABASES_ACTION_REPLIES` in the contract, `x-lastdb-action-replies` in the
generated document). The read-only `schemas` action is also available under an
app's schema read grants, without the `databases` extension. Every other action
requires the extension.

<!-- contract: DatabasesCreateRequest -->
```json
{ "action": "create", "name": "notes" }
```

<!-- contract: DatabasesDatabaseReply -->
```json
{
  "database": {
    "id": "4f1c",
    "name": "notes",
    "state": "ready",
    "default": false,
    "may": { "read": true, "write": true, "propose": false, "attach_files": true, "grant": true, "snapshot": true, "cleanup": true },
    "role": "write"
  }
}
```

| `action` | Request type | Reply type | Owner route |
|---|---|---|---|
| `list` | `DatabasesListRequest` | `DatabasesListReply` | `GET /api/v2/databases` |
| `create` | `DatabasesCreateRequest` | `DatabasesDatabaseReply` | `POST /api/v2/databases` |
| `accept` | `DatabasesAcceptLinkRequest` | `DatabasesDatabaseReply` | `POST /api/v2/databases/accept` |
| `schemas` | `DatabasesSchemasRequest` | `SchemasListReply` | `GET /api/v2/schemas?database=` |
| `declare_schema` | `DatabasesDeclareRequest` | `AppDeclareSchemaReply` | `POST /api/v2/apps/declare-schema` |
| `grant` | `DatabasesGrantRequest` | `DatabasesGrantReply` | none: a signed `grant` entry |
| `remove_member` | `DatabasesRemoveMemberRequest` | `DatabasesGrantReply` | none: a signed `grant` entry with renew-until now |
| `grants` | `DatabasesGrantsRequest` | `DatabasesGrantsReply` | none: the folded signed grants |
| `heads` | `DatabasesHeadsRequest` | `DatabasesHeadsReply` | none: the held publisher stream tips |
| `relays` | `DatabasesRelaysRequest` | `DatabasesRelaysReply` | none: the latest signed relays entry |
| `bootstrap_relay` | `DatabasesBootstrapRelayRequest` | `DatabasesBootstrapRelayReply` | none: the first signed relay URL |
| `share_link` | `DatabasesShareLinkRequest` | `DatabasesShareLinkReply` | none: local open material |
| `write_status` | `DatabasesWriteStatusRequest` | `DatabasesStatusReply` | none: the rows of the store |
| `publication_status` | `DatabasesPublicationStatusRequest` | `DatabasesGrantReply` | none: durable relay ack of an authored grant |

- `database` is the id or the name. Omit it and the call uses the default database. A bad value is `invalid_request` and the message is `invalid database identifier`. `list`, `create`, and `accept` reject the field as `unknown field database`.
- `accept` takes open material: required `link` and optional `name`. It registers a received `signed_log` database. A malformed token is `invalid link`. Sealed LastDB Cloud invitations are not accepted.
- `share_link` mints local open material. The reply field `link` is one opaque token, a share link v2 (`contracts/portable_formats`, with sample vectors): `lastdb-read-v2.` plus base64url of RFC 8785 JSON. It is not a URL, so the content key does not land in a query string, a browser history, or a proxy log. The token carries the relay that serves the database (`relay`), the database id, the owner's node key (`owner`), the owner's stream (`stream`), the key epoch (`key_epoch`) and the content key, from this node's relay connection and the home identity. A reader ignores members it does not know; a link of a newer version is refused with an error that says to update the app. It does not call LastDB Cloud (`blob/bytes` or share members). It carries no member identity and it is not sealed to a recipient. People may wrap the token as a hand-off consent code. Membership is only the signed grant chain (`grant` / `grants`). A credentials failure uses the two connection answers in Errors.
- A successful `share_link` confirms local ownership and verified connection metadata. It does not confirm cloud payment, grant publication, or delivery; each cloud operation checks its own authorization. Historical sync errors remain visible in status and do not authorize or refuse this local content-key export. A hand-off must separately confirm its grant publication and paid transport operations.
- A database has no kind and a node keeps no sharing spec. A create that names `kind`, `spec` or `sharingMode` is `invalid_request`, and a row carries none of them.
- A present `Idempotency-Key` header on `create` is forwarded. On any create it is a retry key: 1 to 128 visible ASCII bytes (a 64-hex value is still accepted, as a key). The node derives the database key from its node seed and the key, so the database id is not the key; read it from the reply. It also derives the birth salt and authors the birth at a fixed time, so a retry returns the same database and every device of the owner signs the same birth. A key out of shape is `invalid_request`. An absent header makes a database with a random key.
- `database` (an id) on a create joins a database that another device of this owner created. It is a 64-character lowercase hex id and takes no `Idempotency-Key`. This device holds no birth material: the birth comes from the relay. Until it arrives, a `/app/v6/write` or a `declare_schema` on that database answers 503 with code `creation_pending` and a `Retry-After` header.
- `include_full` and `include_definition_ids` are booleans. `true` is sent as that query flag.
- Without the `databases` extension, `schemas` returns only entries whose canonical schema names match the app's `access.read` grant, using the same matcher as `/app/v6/read`. This includes `include_full: true` field metadata such as `field_classifications`. The schema `count`, `newer_identity_algo_schemas`, and `newer_identity_algo_count` are computed from those visible entries. An empty read grant returns an empty list. Database selection and a bound app socket's database restriction stay the same as record reads. This permission does not authorize schema declarations, database creation, sharing, or another databases action. Owner callers and apps with the `databases` extension keep their existing unfiltered metadata response.
- `declare_schema` is allowed by the `databases` extension. An app that declared the extension may place a schema. The read list and the write list are not consulted for `declare_schema`. Those lists govern `/app/v6/read` and `/app/v6/write`.
- On the app socket `declare_schema` takes an optional `app_id`. A present string is passed to the owner handler as that `app_id`. Omit the field and `app_id` is the calling app's id. The owner handler requires that name to be `{app_id}/{local}`, or a local name with no slash, which it prefixes with the app id. An app places a schema in another namespace by setting `app_id` to that namespace, with two cross-namespace limits: `retention` is only allowed on the calling app's own namespace (otherwise 403 `permission_denied`), and key marks (each declared field's `key`) merge additively onto the installed schema — existing marks are always preserved when omitted, new sparse marks may be added on unmarked fields (up to the 16-key limit), and attempting to modify or clear an already-installed mark is refused with 403 `permission_denied`. Those same cross-namespace limits apply on the owner socket (`owner.sock`) whenever the caller passes the optional `X-LastDB-App` header with a value different from `app_id` (used e.g. by `lastdb app install` on `POST /api/v2/apps/declare-schema` and `POST /app/v6/x/databases` `declare_schema`); omit `X-LastDB-App` on `owner.sock` for unattributed owner authority. Without `app_id`, the owner handler refuses a foreign namespace: `invalid_request` and the message is `schema.name namespace must match request.app_id`. A missing or empty name is the owner handler's refusal. On the owner socket `app_id` is required. A missing or empty value is `app_id is required`.
- `intent` is `catalog_sync`. Omit it for that value. `retention` sits beside `schema`, not inside it. It has `ttl_ms` (required; milliseconds, at least one hour and at most 3650 days) and optional `confirm_expire_existing`.
- `grant`, `grants`, `heads`, `relays`, and `bootstrap_relay` are answered on this node from the signed log. `grantee` is a 64-character lowercase hex node key, or `any` (public read, which only `read` can give). `role` is `read`, `submit`, or `write`. Every grant has a grant end, `until_ms`, in milliseconds since the epoch (exclusive): in the future and at most one grant period (`period_ms`, default 24 hours) ahead, and one period after signing when omitted. `period_ms` is a default of this call and not a field of the signed grant, which carries its end only. The reply to `grant` and `remove_member`, and each member of `grants`, name a grant's fields as the request and the signed entry do: `until_ms`, `period_ms` (the time from signing to the end), `renew_until_ms`. `renew_until_ms` (renew-until, in the future) asks owner devices to renew the grant: in each sync turn, an owner device renews a grant whose newest grant ends within half a period while renew-until is ahead, copying its role and renew-until. A role change is a new grant, so a weaker role applies from the next period. `remove_member` writes a grant that copies the grantee's newest grant with renew-until now: renewal stops, and access ends at the current grant end. The relay checks only `until_ms`. `grant` authors a publisher-signed `grant` entry with this node's key and device, accepts it locally, appends it to the signed log, and wakes sync. `entry_id` and `seq` name that entry, and `until_ms`, `period_ms` and `renew_until_ms` describe it. Grants only add: a grantee holds the strongest role among its grants still in force, and a grant ends only when its `until_ms` passes. There is no revoke, and a weaker grant does not narrow a stronger one. `grant` and `remove_member` are served where this node's key may make grants (`may.grant` of the row); where it may not, they are 403 with the message `this node's key may not sign that entry in this database`. An unknown database is 404. Before this database has published its first snapshot, `grant`, `remove_member`, and `publication_status` answer 503 `busy` with a `Retry-After` header and the message `this database must publish its first snapshot before signing authority entries`. The node signs no authority entry. Send the same call again after the wait.
- `grants` lists each member (`signer`, its node key) with its strongest role in force now, and `until_ms`, the latest end among its grants of that role or stronger; `any_until_ms` is the latest end of public read. A key whose grants have all ended, and a key that was never granted, are absent. `any` is `read` while public read is in force. `heads` and `relays` read the owner-signed tips (each head: `stream`, `seq`, `entry_id`) and the latest signed relays entry. `bootstrap_relay` returns the first signed relay URL and is 404 when no relays entry is held. It does not store the URL. This node syncs with `LASTDB_RELAY_URL` when that is set, and otherwise with the LastDB Cloud API in its saved cloud credentials, which serves `/relay/v3`.
- The embedded node and `lastdb_ffi` expose the same grant chain without the socket: `grant(database, grantee, role, period_ms)` (grantee is a node key or `any`), `grant_renewing(..., renew_until_ms)` for a grant owner devices renew while renew-until is ahead, `remove_member(database, grantee)` to stop renewal, and `grants(database)` for members plus `any_until_ms`. Public read that stays on until it is turned off uses `grant_renewing` with grantee `any`, role `read`, a period from 1 second to 366 days, and a future `renew_until_ms`, then `remove_member` with `any`.
- A write that becomes a proposal (see [Write](#write): HTTP 202, `pending`) is signed as a `proposal` entry on this node's own stream and put in the spool of the store, which sync sends. `submission_seq` is that entry's `seq` on this node's stream. No record is written. Only a member with a `submit` grant signs proposals; a member with a `write` grant writes directly on its own stream and does not propose. The revision a replace or delete names is the revision this node shows for the record. The node signs it as the stamp of the write that won that record in its store, and the node that decides checks it against the stamp its own store keeps, so it matches across nodes even though each node keeps its own record revision. For a proposer with a `submit` grant, a node that decides accepts a create, and a replace or delete only when the proposer created the record (the record's `created_by` is the proposer) and the expected state holds. A proposal that is declined (for example when the expected state no longer holds) is cited in a `heads` entry and ends `not_accepted`. Before it signs a proposal, this node runs that same rule on it, from what its own store holds (its role now, the record's `created_by`, the record's state). A change that would not be accepted is refused at once: nothing is signed, nothing is sent, and `write_status` answers `unknown` for the id. With a `submit` grant, a replace or delete of a record another node created is 403 `not_record_creator`. A change whose expected state the record does not have (a create of a record that exists, a replace or delete at a revision the record is not at, or of a record that is gone) is 409 `expected_state_mismatch`; read the record again and make a new change. Do not retry either as it is. The check is a prediction: a change that passes is sent, and it can still end `not_accepted` when the record changes before it is decided. An `Idempotency-Key` already used for another mutation is 409 `conflict`. An entry the node cannot confirm is 503 `busy` with the message `shared mutation was not confirmed` and `Retry-After`. `write_status` answers `{mutation_id, status}` from the rows of the store, for any database: `pending` while undecided, `published` once a node that decides incorporated it, `not_accepted` once it was declined (both are final), and `unknown` for an id under which this node signed no write that waits (a write the node applied itself does not wait).
- Except for `action: "schemas"`, an app that did not declare `databases` is `permission_denied` with `the app {id} did not declare the extension databases`, before the body is checked. A body that is not one of the action types (an unknown `action`, an unknown member, a missing member, a value of another type) is `invalid_request`.
- A success reply is the reply type of the action. A refusal is the error envelope. `no_cloud_account` is 409 and the message is `this node has no cloud account`.
- `grant`, `grants`, `heads`, `relays`, and `bootstrap_relay` ask the node for this database's cloud state before they author or read signed log. `share_link` needs saved local cloud credentials for environment and account scope, and does not call LastDB Cloud. No cloud account is final: the code is `no_cloud_account`, do not retry. Connected and unconfirmed is `busy`: the signed entry or saved credentials could not be confirmed. The cloud enforces payment on its paid operations.
- The `list`, `grants`, `heads`, `relays` and `schemas` actions return complete lists. They accept no cursor. The reply carries `next_cursor` set to null. Older nodes omit it on `heads`. Pagination would require a separate action that the client can discover.
- A `list` without a database binding may include `sync_notice` for this node. Database-bound sockets never receive it. For payment actions, optional `billing_host` gives the public hostname. Accept only the Cloud domain or a direct subdomain and use the fixed HTTPS billing path. If absent or unrecognized, offer the owner CLI commands. Its `state` may be `off` (the owner opted out), `payment_failed`, `payment_required`, or `unavailable` (verification failed). Ignore unfamiliar states. A known `billing_after_ms` gives the earliest time cloud copies may be deleted for nonpayment, or after free months ended with no subscription, in Unix milliseconds. An absent notice gives no guarantee about sync or payment. This is local status only. Reading it cannot contact the payment provider or change a subscription.
- Every row of `list`, and the `database` object of `create` and `accept`, says the same things about any database of this node. `default` is true for the one database a call reaches when it names none. `may` is what the node's key may do there now: `{ "read", "write", "propose", "attach_files", "grant", "snapshot", "cleanup" }`, each true or false. Each is one answer of the admission function the relays also run (`mutation_log::admit`), from the birth and the grants the store of the database holds. The key that signed the birth holds all of them. A key with a `read` grant holds `read`. A key with a `submit` grant holds `read` and `propose`. A key with a `write` grant holds `read`, `write`, and `attach_files` (`propose` is `false`: it writes directly on its own stream rather than proposing). `role` is the role the grants give this node's key, when they give one. A database whose store is not open yet has no `may`. A row names no kind of database: the fields `kind`, `access` and `selfAccess` are removed in API version 50.
- `grant`, `remove_member`, `share_link`, a schema declaration, and `POST /api/v2/backup/snapshot` are owner-only operations (served where this node owns the database, i.e. signed its birth, and refused with 403 for any member grant including `write`). The messages name the key: `this node's key may not sign that entry in this database` (grant, remove_member), `this node's key may not share this database` (share_link), `this node's key may not change the schemas of this database` (a schema declaration, seed or drop), `this node's key may not publish a snapshot or sweep the relay storage of this database`. `grants`, `heads`, `relays` and `bootstrap_relay` read the signed chain of any database of the node.
- Every database — the default database included — follows one sharing rule with no exemptions: what the signed grants let this node's key do there (`may.grant`). A default database, a database this node made, and a database that a restore brought back are all the same case: the node holds the key that signed its birth, so it may make grants and mint a `share_link`. A node keeps no sharing spec and a restore needs none. A link is made only where this node owns the database (its key signed the birth, `may.grant`); otherwise the refusal is 403 `this node's key may not share this database`. Accepting a link that names a database this node already owns (default or otherwise) is refused uniformly with 400 `database selector already in use`. App access declarations cover schemas and extensions. A database-bound launch sets the scope for that connection.
- `role` is `read`, `submit` or `write`. The key that signed the birth reports `write`. A public `any` grant gives `read`. A key whose grants have all ended has no role, and the row omits `role` unless public `any: read` is in force. The list reads it from the grants the store holds. It does not call the cloud. The row field `state` is `ready` when this node holds the signed birth of the database, and `restoring` otherwise.
- A received database in `list`, and the `database` object from `accept`, includes `publish`. An owned database omits it. `pending` is how many of this node's signed entries the relay has not yet acknowledged: the signed log entries past the upload cursor. It is null until a path in this process reads the log and records the count, including after a restart. It is 0 when the registration is not a signed log. A number is the count last recorded. The list does not open a store to read it. `last_attempt` is null until this process tries to upload that log, and null again after a restart. It is `{at_ms, outcome, status}`. `at_ms` is the attempt time in milliseconds since the Unix epoch. `outcome` is `confirmed`, `refused`, or `unconfirmed`. `status` is `{"kind": "http", "status": <HTTP status>}` when the relay answered, `{"kind": "failure", "reason": <reason>}` when the turn stopped before that answer (for example `no_credentials`), or null when the attempt failed before a status. `confirmed` means the relay accepted the append batch. `refused` is HTTP 401 or HTTP 403. Any other unconfirmed append stays past the upload cursor and is retried.
- Record reads and writes in a named database stay on `/app/v6/read` and `/app/v6/write` under the app's schema grants. This extension adds none.
- The call does not serve backup, cloud, status, registration, or members.
- The app socket does not serve `POST /api/v2/apps/declare-schema`. An app places a schema with `declare_schema`.

## Errors

The app OpenAPI document maps each error code to its HTTP status in
`x-lastdb-error-http-status`. Clients check both the route's declared statuses
and this mapping before retrying a refused call. A failed item inside a read
list has no HTTP status of its own. The list can still return HTTP 200.

Starting with SDK 7.12.0, a new error code with an unfamiliar 4xx or 5xx
status uses the route's `default` response. A valid `ErrorEnvelope` is required.
Starting with SDK 7.20.0, a known code on a status the route does not declare
also uses `default`, when the status is that code's own. A known code on any
other status remains a protocol error. Redirects
and undeclared successes remain protocol errors. Older clients may reject a
new status, so the node must keep sending the established statuses to them.

Every refusal of every route, at every status, has one body: an `ErrorEnvelope`
with `kind` `error` and an `error` that is an `Error`. Each item error of a read
reply is the same envelope; its `kind` tells it apart from a records or keys page.

<!-- contract: ErrorEnvelope -->
```json
{ "kind": "error", "error": { "code": "invalid_request", "message": "unknown field kind", "retryable": false } }
```

`Error` has these members:

| Member | Presence | Meaning |
|---|---|---|
| `code` | always | One `ErrorCode`, snake_case. The list is open: a newer node may send a code this client does not know. The client reads it as `unknown` and does not check its status. |
| `message` | always | A sentence for people. It can change; a program reads `code`. |
| `retryable` | always | True when the node refused before it changed anything and the same request can pass after the wait. A client decides a retry from this member alone, also for a code it does not know. |
| `retry_after_ms` | when the node names a wait | The wait before a retry, in milliseconds. The `Retry-After` header carries the same wait in seconds, rounded up. |
| `request_id` | when the node gives one | The id of the request in the node's log. |
| `index` | when the refusal concerns one item | The zero-based position of the mutation or the read. |
| `reason` | when a write condition failed | `exists`, `absent`, or `revision`. |
| `detail` | when the node builds a structured body | One `ErrorDetail` (see below). |

`index`, `reason`, `detail` and `retry_after_ms` are omitted on status 500, and `retryable` is false.

Each code has one HTTP status:

| Status | Codes |
|---|---|
| 400 | `invalid_request`, `key_filling`, `invalid_share_configuration`, `read_resource_limit`, `unknown_fields` |
| 402 | `payment_required` (owner routes only) |
| 403 | `permission_denied`, `not_record_creator` |
| 404 | `not_found`, `schema_absent` |
| 409 | `conflict`, `no_cloud_account`, `expected_state_mismatch`, `version_mismatch`, `cas_conflict`, `needs_upgrade` |
| 413 | `too_large`, `field_value_too_large` |
| 503 | `busy`, `upgrading`, `creation_pending`, `share_configuration_unconfirmed`, `schema_blocked`, `write_resource_limit`, `compaction_behind` |
| 500 | `internal` |
| 507 | `storage_full` |

- `key_filling`: a read through an alternate key that is still being filled after
  the node's 10 second wait. Retry the affected read after `retry_after_ms`.
- `read_resource_limit`: request fewer records or fields before trying again.
- `write_resource_limit` and `compaction_behind`: the node needs time to catch up.
  Follow the wait in the refusal.
- `schema_absent`: no schema of that exact name is on this node (not installed or
  not loaded here).
- `not_record_creator` and `expected_state_mismatch`: this node refused a
  `submit` member's proposal by the record rule (see [Write](#write)).
- `version_mismatch`: an app registration that declares another
  `app_api_version` than this node serves.
- `needs_upgrade`: the database holds a change of its owner that this LastDB does not
  understand, so this device refuses every write to it until LastDB is upgraded. Reads
  go on. The message names what is not understood and, when the change says so, the version
  it needs ("needs protocol level 2; this LastDB reads up to level 1"). Not retryable.
- `upgrading`: a prepare-stop upgrade hold is set. `creation_pending`: a joined
  database's birth has not arrived from the relay.
- An unknown path answers 404 `not_found`. A known path with another method, and
  an HTTP version other than 1.0 and 1.1, answer 400 `invalid_request`. Request
  headers over the limit answer 413 `too_large`. A node sends no 405, 431 or 505.
- A request that names a field, an action or another name its type does not have
  answers 400 `unknown_fields`, on both sockets and on every route.
- A full worker queue answers 503 `busy` with `Retry-After`, on both sockets.

`ErrorDetail` carries only the extra data of a refusal that has some, tagged by
`kind`. The code, the message and the retry members are never repeated in it. The
list is open: a client reads a `kind` it does not know as `unknown` and acts on
`code` alone.

| `kind` | Code | Members |
|---|---|---|
| `cas_conflict` | `cas_conflict` (409) | `schema`, `key` (a `Key`), `expected`, `actual` (omitted when no record holds the key) |
| `field_value_too_large` | `field_value_too_large` (413) | `size`, `limit` (bytes) |
| `storage_full` | `storage_full` (507) | `cause` |
| `unknown_fields` | `unknown_fields` (400) | `schema`, `unknown_fields`, `available_fields` |

<!-- contract: ErrorEnvelope -->
```json
{
  "kind": "error",
  "error": {
    "code": "unknown_fields",
    "message": "Field 'colour' not writable on schema 'notes/Note'. Available: author, title",
    "retryable": false,
    "detail": {
      "kind": "unknown_fields",
      "schema": "notes/Note",
      "unknown_fields": ["colour"],
      "available_fields": ["author", "title"]
    }
  }
}
```

A refusal with code `busy`, `upgrading`, `creation_pending`, `schema_blocked`,
`write_resource_limit`, `compaction_behind`, `share_configuration_unconfirmed`
or `key_filling` sends a `Retry-After` header.

Sending a call again:

- A read is always safe to send again.
- On 503, retry automatically only when `retryable` is true. A `Retry-After`
  header alone does not authorize repeating a write.
- A write list is `create`, `replace` and `delete` mutations that each carry a
  condition, so a second send that finds the first one applied is a 409
  `conflict`, never a second change. A write that may become a proposal is sent
  again with the same `Idempotency-Key`.
- Do not send a write again after a timeout or a broken connection (the outcome
  is unknown: read the records), after a `conflict`, or after another 4xx code.
  `key_filling` is the one 400 to read again.
- Both SDKs do this in every generated method: a refusal marked `retryable` is sent again
  after `retry_after_ms` (else `Retry-After`), up to the
  `x-lastdb-retry` policy (its `timeout_ms` is the default wait for one run), and a read list over 64 items is split
  into several calls (`x-lastdb-batch-limit`, `split: true`). A split read list is not atomic. A write
  list over 1024 mutations is refused before anything is sent (`split: false`): a write is one atomic
  request, and an app that writes more sends several writes itself. On `/app/v6/read`
  (`x-lastdb-item-retry`) the SDK also sends again, with the same policy, only the items whose
  result is a retryable `ErrorEnvelope`, and puts the new results in their places.
  Starting in SDK 7.11.0, Rust and TypeScript wait for the longest delay among
  those items. Each missing delay uses the usual increasing wait. If the wait
  exceeds the configured maximum, the client returns the current refusals
  without retrying early. Python callers handle retries themselves.

A local sharing call has two connection-related refusals. An app does not guess
which one it saw.

- No cloud account: 409 `no_cloud_account`, message
  `this node has no cloud account`, no `Retry-After`. Do not retry. The code is
  its own value so that an app does not read it as `conflict`.
- Connected, and the answer could not be confirmed. A grant call answers 503
  `share_configuration_unconfirmed` with the message `signed grant was not
  confirmed` when the signed entry did not reach local acceptance and the signed
  log. For `share_link`, saved credentials that could not be read or verified are
  503 `share_configuration_unconfirmed` too. The node sets `retryable` to false.
  Wait at least the time in `Retry-After` and check the current grants or
  connection before deciding whether to make a new request.

Before a database has published its first snapshot, `grant`, `remove_member`,
and `publication_status` answer 503 `busy` with `Retry-After` and the message
`this database must publish its first snapshot before signing authority entries`.
Send the same call again after the wait.

## The SDKs

Both app SDKs are generated at build time from the two OpenAPI documents of
`contracts/lastdb_api`: `@lastdb/app-sdk` by `scripts/ci/ts_sdk_gen.py` (`npm run generate`) and
the Rust crate `lastdb_app_client` by its `build.rs`. The generated code is not committed. The
clients include helpers for common operations and send requests over the Unix socket
(`src/transport.ts`, `src/http.rs`).

To edit a few fields, use `update` with the complete row returned by a read and
the same schema and database. This keeps fields added by newer apps. The SDK
copies the fields, applies `set` and `remove`, and sends one `replace` using the
original key and revision. It makes no extra read. It leaves file attachments
alone. Each named field is replaced in full, including any nested object or
list. Setting a field to null and removing it are separate operations. A field
cannot appear in both lists. A stale revision returns the usual conflict.
Use `replace` directly when supplying the entire new record is intentional.

The documents carry everything a client needs, as OpenAPI extensions:

- each header parameter of an operation, with `required` and `x-lastdb-header-source`
  (`client_name`, `app_id`, `process_id`, or `caller` for a header the caller passes, such as
  `Idempotency-Key`);
- `x-lastdb-request` and `x-lastdb-reply`, the request and reply schema of the operation;
- `x-lastdb-action-requests` and `x-lastdb-action-replies` on `/app/v6/x/databases` and
  `/app/v6/x/mailbox`, the request and reply schema of each action;
- `x-lastdb-batch-limit` on `/app/v6/read` and `/app/v6/write`: the list field, the reply field, the
  limit, the count the reply adds up (`written`), and `split`: true when a client sends a longer list
  in parts (read), false when it refuses one (write);
- `x-lastdb-item-retry` on `/app/v6/read`: a list item whose result is an `ErrorEnvelope` with a
  retryable code is sent again on its own;
- `x-lastdb-retryable` and `x-lastdb-retry` on the `ErrorCode` schema: the codes to send again
  and the policy (attempts, first delay, longest `Retry-After` obeyed);
- `x-lastdb-socket` on each document: the socket rule (`LASTDB_SOCKET_PATH`, else
  `owner.sock` in `LASTDB_HOME`, else in `~/.lastdb`) and the app id variable `LASTDB_APP`.

Each SDK has one method for each operation (TypeScript: the operation id; Rust: its snake_case
form) and one for each action (`databasesCreateAction` / `databases_create_action`). A method
takes the path parameters, the request, and call options (`Idempotency-Key` where the route
reads it, a timeout, a retry policy). A refusal is a typed error with its `ErrorCode`; a reply
of another shape is a contract mismatch.

```rust
use lastdb_app_client::{CallOptions, Client, ReadRequest};

let client = Client::connect("my-app")?;
client.check_version()?;
let reply = client.read(&ReadRequest { reads }, &CallOptions::NONE)?;
```

```ts
import { connect } from '@lastdb/app-sdk';

const db = connect({ appId: 'my-app' });
await db.checkVersion();
const { results } = await db.read({ reads });
```

## Access declaration

`lastdb app publish` runs the same steps against the DEV and the PROD registry.
Connect a home (`lastdb cloud connect`) with an active paid LastDB Cloud
subscription (`lastdb cloud payment checkout`); the node's own publisher key,
derived from the home's identity, signs the listing (or a delegated CI key
created via `lastdb app publish-key create --app <app_id>` and passed in
`LASTDB_PUBLISH_KEY` signs without a running daemon). The command gets a
temporary developer API key from LastDB Cloud for the request and revokes it
after, so external developers never need AWS or S3 credentials. On first
publish, the registry claims `app_id` for that account and pins the root
`publisher_key`; every published `(app_id, app_version)` pair is unconditionally
immutable. The README section "Publish an app" names the two options that
replace the key or the credential.

An app published to the registry states the LastDB access it asks for and the
apps it depends on. The developer writes both in the manifest. `dependencies` is
required: an object of app ids to npm-compatible version ranges (`{}` when none).
Publish copies it into the signed body with no inference or default. Invalid
ranges and self-references are refused. Historical arrays remain readable as
presence-only requirements.

```
"dependencies": {"contacts": "^1.0.0"},
"access": { "read": ["notes/Note", "notes/Tag"], "write": ["notes/Note"], "extensions": ["changes"] }
```

An app that works on schemas it cannot name in advance writes `"*"` in place of
the list, for `read`, for `write`, or for both:

```
"dependencies": {},
"access": { "read": "*", "write": ["notes/Note"], "extensions": ["changes"] }
```

`lastdb app publish` replaces each named schema with a pair: the name and the
definition ID of the manifest's own declaration of that schema. The definition ID is the schema id:
SHA-256 over the schema's name, primary key and field names and types (`schema_types::schema_id`);
a change to a description, a display name or a field mark keeps it. Publish computes the ID
the way the node does when it stores the schema, so the node does not need to hold
the new version yet. A name that the manifest does not declare is refused. When the
node holds an older definition of a schema, publish prints a note and goes on.
`"*"` stays `"*"`. The result
goes into the listing, under the publisher signature:

```
"access": { "read": { "notes/Note": "9f2c…", "notes/Tag": "41ab…" },
            "write": { "notes/Note": "9f2c…" },
            "extensions": ["changes"] }
```

```
"access": { "read": "*", "write": { "notes/Note": "9f2c…" }, "extensions": ["changes"] }
```

- Access is per schema, not per field. A read returns the whole record.
- `read` and `write` are independent. A schema on `write` alone cannot be read.
  `"*"` on one side does not grant the other side.
- An extension is a plain name with no version. `"*"` is not an extension value.
- A declared dependency is a plain dependency. The app may run any of its
  commands, and the dependency runs as itself: its own app id, bound socket,
  grants and real data folder (`<apps root>/<dep>/data`, read-write inside the
  caller's sandbox). Declaring the dependency is the whole permission; no
  extension is needed.
- `"*"` in `read` or `write` is allowed at every app API version. Publish copies
  it into the listing as `"*"`.
- Install displays `access` alongside the install steps and highlights
  high-privilege grants (`"*"` schema wildcards and the `app_bind`,
  `databases`, and `mailbox` extensions). The first install
  of an app the owner names needs consent (interactive confirmation or
  `--accept-install`). An upgrade of an installed app applies automatically,
  even when it changes install steps or widens `access` (adding an extension,
  expanding `read` or `write` to `"*"`, or adding a cross-namespace schema).
  A dependency installed or changed by the resolver needs no consent.
- Install refuses a listing that names an extension this build does not have.
- Every managed app (whether installed from the registry, `lastdb app install --from-checkout`, or `lastdb dev install`) must declare `"access"`.

Install places each schema named in `read` or `write` at the signed definition
from the app's own `lastdb-app.json` at the signed commit. The installer
verifies the manifest entry against the signed definition id and fails closed
on a missing or mismatched definition. `"*"` places nothing by itself. Names
on the other side are placed as usual. When either side is `"*"`, install also
places every schema in the manifest `schemas` array that no side names. The
listing signs that commit, so the entry is the publisher's statement. The
installer prints `placed schema <name> from the app's manifest`. When neither
side is `"*"`, a manifest schema that no side names is not placed.

The installer reads the node's schemas once. A name already at the definition
being placed stays, and its retention stays. For a name in the access block,
only the matching manifest entry is used, and it keeps its retention. A
schema the access block does not name is not placed, unless a side is `"*"`
and the manifest lists it. A listing or manifest without an `"access"` declaration is refused.
If the manifest does not supply the signed definition, install fails and the
previous version stays active.

A manifest schema placed because a side is `"*"` has no signed definition id
in the access block. The node already holding that name at the manifest's
definition id is left as it is. The node holding a different definition is
posted that manifest declaration, which is what install already does for a
named schema once the manifest entry is the definition. The node merges a
compatible declaration into the installed schema superset: new fields union
into the catalog, omitted fields and their marks stay in place, and fields may
be marked or unmarked as an alternate key or as sorted. It refuses a
declaration that changes an existing field's type or non-empty description,
changes `file_required` or the primary key, or sends `record_keys.alternates`
(record_keys holds only `primary`). That refusal fails the install, and the previous
version stays active.

The declaration is recorded with the install. The installer registers it when
that version is activated, and again when a failed activation or a rollback
restores the previous version. A person who runs `lastdb app install <app>` or
`lastdb app upgrade <app>` also registers when that version is already active,
so a lost grant can be restored. The registry poll does not. The poll is
`lastdb app upgrade --all` with `LASTDB_APP_REGISTRY_POLL=1`, and an app that
is already at the listed release is left as it is. The launcher does not
register. The app socket serves the app under the grant the node holds.

## What an app may rely on

The app contract has two parts: the shape of the calls on this page, and the
behaviors below. LastDB proves each behavior on every build and on every
released bundle, with a sample app of its own repository
(`scripts/operations/app_contract_conformance.py`). LastDB does not install or
run your app to learn whether a change is safe.

| Behavior | What the node promises |
|---|---|
| `write-read` | A write that is acknowledged is returned by a read of its primary key. |
| `range` | A read under one hash returns its records in range order, within the given bounds. |
| `alternate-key` | A read through a field marked as an alternate key returns exactly the records that carry that value. |
| `batch` | One request with several reads or writes answers each one; a batch of writes is all or nothing. |
| `keys-listing` | The paged listing of a schema's primary keys returns every key once. |
| `grant` | An app reads and writes only the schemas of its grant; anything else is refused with the stated error. |
| `declare` | Declaring a compatible schema again keeps existing records readable. |
| `errors` | Each refusal has the documented status and error shape. |
| `mailbox` | The mailbox extension is required, statements bind app and purpose, sealed plaintext is app-scoped, and invalid explicit paid targets are refused before cloud access. |
| `managed-extensions` | A managed install can grant the advertised app API extensions; an unknown extension is refused without changing an installed app. |
| `managed-step-stdio` | Managed app lifecycle steps can inspect and write their inherited stdout and stderr; on macOS, a step cannot replace its managed log, read its contents, or inspect another app's log. |
| `bound-capability-socket` | A per-app capability socket bound directly or through `app_bind` serves `GET /app/v6/version`, enforces the bound app's grant regardless of `X-LastDB-App`, and pins reads and writes to its bound database. |
| `changes-feed` | An app granted `changes` reads numbered record writes and deletes in commit order with `after`, `through`, `head`, `deleted`, and `schemas` filtering. |
| `record-files-and-inline` | A record links an external file outside the node home, reports its path on `file: true` and clears it on null, and stores an `inline_file` with its SHA-256 and base64 bytes. |
| `compound-alternate-key-order` | A compound `order_by` alternate key returns records in its declared typed order across range bounds and paged cursors. |
| `asymmetric-access-and-restricted-schemas` | Read and write schema grants are enforced independently, and an app with read grants can call `databases` `schemas` without the `databases` extension, seeing only its granted read schemas. |
| `sorted-field-range` | A field marked `sorted` answers single-element typed array range bounds (`prefix`, `start`, `end`) in typed sort order across paged cursors. |
| `wildcard-schema-access` | A `"*"` schema grant on `read` or `write` admits every loaded schema on that side, including cross-namespace schemas, while leaving the other side independent. |
| `record-author-attribution` | Records read from a shared database report `created_by` and `updated_by` author node keys from the signed log; personal database records omit both keys. |
| `dynamic-field-key-evolution` | A compatible schema re-declaration can add fields and mark or unmark alternate-key and `sorted` fields while backfilling and serving existing records. |
| `managed-app-launcher` | Launching an installed app command supplies `LASTDB_APP`, `LASTDB_APP_DATA`, `TMPDIR`, `LASTDB_HOME`, and a bound per-app capability socket in `LASTDB_SOCKET_PATH` (or `<LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock` when unbound). |
| `restart` | All of the above hold after a clean stop and start and after a crash. |
| `shared-write` | In a shared database the same write call answers by what the node's key may do there: applied, pending with a mutation id, or refused; `write_status` then answers pending, published or not accepted for that id. |
| `shared-read` | A write that is applied or published in a shared database is returned by the same read call on every node that accepted the share, and still after that node restarts. |

The list is `APP_BEHAVIORS` in `contracts/lastdb_api/src/behaviors.rs`. Within
one app API version it only grows. Rely on a behavior of the list, not on
something the node happens to do today.

Your side: in your own repository, install a released LastDB and run the real
commands of your app on it when your app changes. If your app breaks on a
LastDB build that kept the contract, report the behavior you relied on. LastDB
adds it to the list and proves it from then on.

## Versions and listings

`API_VERSION` (2) and `APP_API_VERSION` (6) live in
`contracts/lastdb_api/src/version.rs`. An app asks `GET /app/v6/version`, on its own
socket. The `AppVersionReply` carries the app API version, the node key, the
build, and the list of extensions (open: a client ignores a
name it does not know). A client asks `GET /app/v6/features` for the operations,
actions and explicitly advertised request options the node implements. It does not carry
`api_version`.

<!-- contract: AppVersionReply -->
```json
{
  "app_api_version": 6,
  "signer": "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
  "build": "lastdb 0.0.0",
  "extensions": ["app_bind", "changes", "databases", "mailbox"]
}
```

The owner socket alone serves `GET /api/v2/version`. Its `VersionReply` adds
`api_version` and the instance id, for the CLI of the same build.

<!-- contract: VersionReply -->
```json
{
  "api_version": 2,
  "build": "lastdb 0.0.0",
  "extensions": ["app_bind", "changes", "databases", "mailbox"],
  "instance_id": "1c9e",
  "app_api_version": 6
}
```

- There is one version of each and no supported range. App clients check
  `app_api_version` only: `checkVersion()` and `check_version` refuse a node that
  serves another one. `api_version` names the owner socket and the CLI of one
  build. Rust and TypeScript owner clients check it before each administrative
  operation except health and version discovery. The extra request uses the
  same timeout and retry policy as the operation.
- Each contract has its own number, and the `contracts` job of `ci-required`
  holds each to its rule against the base commit. The owner socket and CLI
  (`API_VERSION`) and the home (`HOME_FORMAT`): the snapshot changed if and only
  if the number changed. The app socket (`APP_API_VERSION`), the relay
  (`PROTOCOL`) and the cloud API (`CLOUD_API_VERSION`): what exists never
  changes; a new path, schema or action needs no new number; a change to
  something that exists, or a removal, needs a higher number. A number only rises.
- `APP_API_VERSION` therefore changes exactly when a route, a type or a document
  value an installed app may already use changes or goes away, or when an existing
  frozen CLI command changes its contract. An app declares
  `"app_api_version": 6` in `lastdb-app.json`; the installer sends it in the
  `AppRegisterRequest`, and the node registers only an app that declares the
  version it serves (otherwise 409 `version_mismatch`).

A registry listing is filed under the app API version. The signed listing and
catalogue use the historical name `api_version` for that number. The JSON
output of app withdrawal, revocation and schema provenance also includes
`app_api_version` for clarity. Older output has only `api_version`. New install
receipts expose `app_api_version` at the top level. The signed value in
`listing.api_version` remains authoritative for every receipt.
`lastdb app publish` sends the running node's `app_api_version`. A node reads the
atomic signed catalogue `<channel>/api/6/releases.signed.json` (and
`<channel>/api/6/rank.signed.json` for schema and app dependency ranks). A
listing or a rank filed under another app API version is not read by this build
until the app is republished under version 6.

A change that raises `APP_API_VERSION` leaves apps without a listing at the new
number until each owner republishes. The `ci-required` summary compares the two
versions from source. The App Registry checks which live listings need to
move. A change of only `API_VERSION` moves no listing.

Each `.signed.json` object holds the base64 exact bytes of the document in
`payload` and its KMS Ed25519 signature envelope in `signature` in one atomic
read, so a concurrent publication cannot mix one payload with another's
signature over `registry.list ‖ 0x00 ‖ SHA-256(payload)`, by the pinned registry list key
whose id the signature names. The decoded list has `kind: registry.list` and a required
`expires_at` and `environment`: its `apps` array contains the latest entry per app, and
`releases` contains currently eligible versions. Each entry carries the base64 exact bytes
of its `app.release` statement and the publisher signature over
`app.release ‖ 0x00 ‖ SHA-256(statement)`. A reader verifies the bytes, then reads them,
ignores members it does not know, and skips an entry, rotation or tarball it cannot verify
or read; the rest of the list stays usable. Withdrawals remove every selectable
version in that interface. The client requires a live fetch and keeps a separate
anti-rollback witness; cached history cannot authorize an installation.

Installation resolves the transitive graph against other installed apps before
activation (pass `--exclude-app <app>` to refuse an app anywhere in the
closure). A satisfying installed release stays in place. Any transitive
dependency that must be newly installed or changed is installed or changed
automatically, with no approval step, in interactive and unattended commands,
`lastdb setup --app <id>`, and the background registry poll. Instruction
consent (`--accept-install` on `lastdb app install` or `lastdb setup`) applies
only to the first install of an app a person names. A dependency, and every
upgrade of an installed app (`lastdb app upgrade`, `--all`, the background
poll, a setup re-run, and the revocation rollback of `lastdb upgrade`), applies
its install steps, access and background followers with no consent;
`lastdb app upgrade` has no `--accept-install`. A release that was rolled back
after a failed check is still held until a newer release or
`lastdb app install <app> --channel <channel> --accept-install`; an upgrade keeps the installed
release of that app and still upgrades the others. The repeated health check of
an installed app rolls it back only when the check fails twice, and never
because a probe ran out of time. Conflicts, cycles and excluded apps still fail
before activation. Upgrades, removals and rollbacks preserve dependent apps'
version requirements.
Failed activation restores executable state and reports any schema/data effects
that remain; executable recovery is not a database rollback.

When an app manifest declares `"audience": "private"`, the registry writes its
signed list under `/lists/v3/private/<32-hex>` instead of the public list.
`lastdb app publish` reads the owner metadata, saves the private prefix in a
mode-0600 `private-lists.json` file under the managed apps root, and reports the
non-secret locator `private:<env>:<account>` in its reply. `lastdb app install <app>`
and `lastdb app list <app>` check saved private locators when `<app>` is not on
the public list, and install receipts store `private:<env>:<account>` rather
than the raw private URL. `lastdb app show <app>` reads `GET /v5/apps/<app>` for
the owner, refreshes the saved locator, and displays the list URL (or omits the
raw URL with `--save`).

`lastdb app publish` also sends the app profile: how the app appears in the store.
The profile comes from the manifest alone: `metadata.display_name`, the optional
`metadata.category` (one category id of the registry, for example `productivity`),
the optional `metadata.tags` (at most 5, each 1 to 24 lower-case letters, digits or
`-`), the optional `metadata.native_apps` (links to the app's native apps: a `platform`
id of the registry such as `ios` or `macos` and an `https://` `url`, one for each
platform) and the name and description of each entry of `skills`. A native-app link is
a signed link, not a verified download: the signature says who set the address, and the
registry does not check the bytes behind it. The publisher key signs
it under the label `app.profile`, and the registry keeps the newest one for the app
and publishes it in the signed store document (`/store/v1`). The profile is not part
of a release: a node never reads it to install an app, and an older node ignores the
three manifest members. `lastdb app publish --profile-only` sends the profile of the
manifest without publishing a release, so a category or tag can change between
releases; it reads only the manifest, needs no running node, and replies with the
registry's status of the profile (`stored`). The reply of a release publish is
unchanged: the result of its profile is a note on standard error. `lastdb app
publish --check` reports the profile as its own step. A release published with
`"audience": "private"` sends no profile: the store shows public apps only.

The first time `lastdb app install` installs an app from the public registry on a
machine, it sends one install count for the app (`POST /v5/apps/{app_id}/count`,
body `{"kind": "install"}`), and one for each dependency installed with it. A node
signed in to a paid LastDB Cloud account sends it under a temporary developer API
key, and the registry counts the app once for that account. Any other node sends it
with no credential, and the registry adds it to a separate anonymous total that
weighs far less. An upgrade, an app that is already installed, a private app, a
local index and a dev install send nothing, and nothing is sent when usage counts
are off for the home. The count is sent after the install succeeded; a count that
fails is dropped. The registry publishes the totals in the signed store document.
See `docs/privacy.md`.

Every published release requires a signed source tarball (`<= 5 MiB` gzipped,
`<= 32 MiB` uncompressed). From a clean Git checkout, `lastdb app publish`
automatically runs `git archive --format=tar.gz <HEAD>`, computes
`tarball_sha256` and `size`, signs
`{kind: "lastdb:app-tarball:v1", app_id, sha, tarball_sha256, size}` with the
publisher or delegated CI Ed25519 key, and uploads it via
`POST /v5/apps/{app_id}/tarballs` (where the Registry validates archive safety
and stores it in S3 at `tarballs/<app_id>/<sha>.tar.gz`) before listing on
`POST /v5/apps/{app_id}/releases`. The registry projects that signed metadata into the `tarballs`
map of `releases.signed.json`. `lastdb app install` and `lastdb app upgrade`
fetch, verify, and unpack that S3 source tarball directly (recording
`.lastdb-tarball-manifest.json` and a `.git/lastdb-tarball-head` detached-HEAD
stub) instead of `git clone`, so `"audience": "private"` apps install on
teammate machines without GitHub credentials and external developers need zero
AWS or S3 setup. Before publishing, `lastdb app install --from-checkout <dir>`
stages and activates an unlisted local checkout through the same managed pipeline
(`trust: "local-checkout"`). Public catalogue listings can be browsed with
`lastdb app search [query]`. Tokens in the query narrow it, and every token must
match: `tag:notes`, `category:finance`, `works-with:brain`, `reads:brain/Concept`,
`publisher:name` and `rating:4.5` (a mean rating of at least 4.5). `--sort name` orders the rows by app id instead of by rank
score. `--sort popular`, `--sort rating`, `--sort installs` and `--sort hot` order them by a
number of the signed store document, highest first: the registry's store order, the mean
rating (then the number of ratings), the installs, and the installs of the last 7 days. The registry publishes such a number for an app
only once it is large enough to mean something; until then the rows have none of
`installs_verified`, `installs_anonymous`, their `_7d` counts, `popularity` or `stars`
(the number of ratings at each star value, from 1 star to 5 stars), and
an app without the number comes after the others, in rank order. Installs order by
the verified count first: anyone can send an anonymous count, so it only breaks ties.
`lastdb app rate <app> <1-5>` rates an app that is installed on this node from the public
registry (`POST /v5/apps/{app_id}/ratings`, body `AppRatingStatement`). It needs a node that
is signed in to LastDB Cloud with a paid account, sends a temporary developer API key as a
publish does, and stores one rating for each account and app; a later rating replaces the
earlier one, and the account that owns the app cannot rate it. `lastdb app recommend` lists the listed public apps
that the registry's signed recommendation document relates to the apps installed
on this machine; it sends nothing about the installed apps.

For local `app search`, `app recommend` and `app review` on DEV, set `LASTDB_REGISTRY_INDEX`
to an absolute directory path. Place the signed objects (`releases.signed.json`,
`rank.signed.json`, for `app recommend`, `recommend.signed.json`, and for the store
tokens of `app search`, `store.signed.json`) under
`<channel>/api/<app-api-version>/` and the signed list's source archives
under `tarballs/<app_id>/<sha>.tar.gz`. The CLI verifies the DEV profile's
pinned list key and uses only local archives. PROD always uses its HTTPS
registry for these commands.

Both `withdraw` and `revoke` accept `--app-api-version` as an alias for
`--api-version`. Either spelling selects the app interface.

`lastdb app withdraw <app> --env <dev|prod> --channel <channel> --api-version <n> [--version <ver>]`
uses the connected owner's temporary publishing credential and the typed
`POST /v5/apps/<app>/withdraw` contract. The channel and positive app API are
explicit. Without `--version`, every eligible release of that owned interface is
withdrawn from both signed list formats, including private lists; with
`--version <ver>`, only that single version is yanked while remaining versions
stay eligible. `--json` reports only the app, environment, channel, API,
optional `app_version`, and withdrawal status; it exposes no credential or
private location. Withdrawal leaves installed copies and data intact.

For a compromised release or signing key,
`lastdb app revoke <app> [--channel <channel>] [--api-version <n>] (--version <ver> | --sha <sha> | --delegate-key <pubkey> | --publisher-key <pubkey>) [--reason <text>]`
submits a statement signed by the root publisher key to
`POST /v5/apps/<app>/revoke`. When `--channel` is omitted, `--delegate-key` and
`--publisher-key` automatically fan out across both `next` and `stable` (and
enforcement retracts/blocks releases under that key app-wide across all
channels); `--version` and `--sha` default to `next`. Signed revocations travel
in the v2 `releases.signed.json` catalogue. When `lastdb app upgrade` or
background registry polling sees a matching signed revocation for an active
installed app, it automatically rolls back to a retained unrevoked `previous`
version if one is available, or otherwise deactivates the app (unregistering its
grant, marking its receipt `inactive`, holding the revoked SHA in
`rejected-source`, and refusing launches until a clean release is installed).

`lastdb app rotate-key <app> --new-key <pubkey>` submits a continuity handoff
signed by the current root publisher key to `POST /v5/apps/<app>/key-rotations`.
Signed rotation links travel in the v2 catalogue so existing clients verify an
unrevoked rotation chain from the installed receipt's publisher key to the new
listing's key and upgrade unattended without `--accept-publisher`.

## The app socket

A node serves two fixed sockets in its data directory plus on-demand per-app
capability sockets outside the home (`POST /api/v2/apps/bind`).

| Socket | File | Serves |
|---|---|---|
| Owner socket | `owner.sock` | The app API, plus databases, sharing, status, request counts, the schema catalog, backup, and admin |
| Per-app capability socket | `/tmp/lastdb-app-<uuid>/<N>` | `GET /app/v6/version`, `/app/v6/read`, `/app/v6/write` and `/app/v6/x/<name>`, pre-bound to one registered app grant (and optional `--db` database) |
| Shared app socket | `apps.sock` | Only `GET /app/v6/version`, `/app/v6/read`, `/app/v6/write` and `/app/v6/x/<name>`, to a registered app identified by `X-LastDB-App` (`lastdb dev exec --as-app` and direct app-socket clients) |

- The owner registers one app: `POST /api/v2/apps/register` on the owner socket
  with `{ "app": "notes", "access": { "read": [...], "write": [...], "extensions": [...] }, "data": "<apps root>/notes/data" }`.
  `read` and `write` are each a list of schema names or `"*"`. `data` is
  optional. When present it is the absolute path of that app's data
  directory, a real directory and not a symlink, and outside the LastDB home.
  The reply holds `app`, set to the same app id the request sent. The node
  does not substitute a different id. The reply does not hold
  `expires_in_seconds`. The node keeps one grant per app id: the `read` and
  `write` grants, the `extensions` list, and the data folder when `data` was
  sent. The same app registered again replaces that grant when the read side,
  the write side, the extensions, or the data folder differ. A side is the same
  when both are the same set of schema names, or both are `"*"`. The same grant
  answers success and does not rewrite the file. A grant has no lifetime.
- The owner drops one app's grant with `POST /api/v2/apps/unregister` on the owner
  socket and `{ "app": "<id>" }`. The route is `unregister` because it undoes
  `register` and nothing else. The node does not delete the app's files, its
  schemas, or its records. No stored grant answers success and does not rewrite
  the file. The reply carries `app`, the
  id the request sent, and `removed` (`true` when a grant was dropped, `false`
  when the node held none). A caller that is not the owner gets 403 `the owner
  unregisters an app`. An invalid app id gets 400 `invalid app id`. A body the
  node cannot parse gets 400 `invalid app unregister request: ...`. A body over
  256 KiB gets 413 `app unregister request is too large`. A store failure is
  the same 500 as register, `could not store the app grant`, which the owner
  socket answers as `Internal Server Error`.
- The grants are one file, `app-grants.json`, in the node home beside the
  sockets. The file is mode 0600. The node writes a temporary file and renames
  it into place when a grant changes, and loads the file at start. A missing
  or unreadable file means no grants, and that is not an error. The file is
  not a database file. Backup and cloud sync do not copy it. It holds
  `{ "version": 1, "apps": { "<app id>": { "read": [...], "write": "*", "extensions": [...], "data": "<path>" } } }`.
  `read` and `write` are a list of names or the string `"*"`. The file version
  stays 1. An older node deserializes those fields as name lists, so `"*"`
  fails the file instead of looking like an empty list. A higher version would
  make that node reject every file, including grants that only name schemas.
  `data` is omitted when the grant has no data folder. The node keeps at most
  256 apps. Each name list holds at most 256 names. A schema name is at most
  128 bytes and an extension name at most 40. The file is at most 1 MiB.
- A request on the app socket carries the app id in the header
  `X-LastDB-App`. An app id the node has no grant for is refused with
  `permission_denied` and the message `the app socket needs a registered app`.
  On the owner socket (`owner.sock`), `X-LastDB-App` is optional and is honored
  for caller attribution on `declare_schema` and `POST /api/v2/apps/declare-schema`
  (applying cross-namespace `retention` and key mark limits whenever
  `X-LastDB-App != app_id`).
  While the app is still installed, `lastdb app install <app>`, `lastdb app
  upgrade <app>`, or a rollback registers the grant again. The registry poll
  does not. `lastdb app remove <app>` drops the grant on purpose. An app id is
  a plain app name, checked with the same rule the launcher and the installer
  use.
- Any route other than the app API answers `not_found` on the app socket.
- A read names only a schema the app's `read` grant allows, a write only one
  its `write` grant allows, and an extension only one in its `extensions` list.
  `"*"` allows every schema on that side. Anything else is `permission_denied`.
  A read refusal is per item; a write refusal refuses the list.
- The name must be the exact name of a schema on the node. A loose spelling
  that the owner socket would resolve is `not_found` here. An undeclared name
  is still `permission_denied`. `"*"` does not add a schema directory. The app
  socket still serves only `/app/v6/read`, `/app/v6/write`, and `/app/v6/x/<name>`.
- The app socket has its own four workers and its own request budget. Load on
  it can delay only other requests on the app socket, never the owner socket.
- A request body on the app socket is at most 8 MiB. A larger one answers
  `too_large`.
- `changes` returns entries for schemas the `read` grant allows. Without a
  `schemas` filter, a named grant returns all of those names, and `"*"` returns
  entries for every schema. A `schemas` filter still limits the entries. An
  app whose read grant names nothing gets `permission_denied`.
- The owner socket also serves databases, sharing, status, request counts
  (`GET /api/v2/ops`), the schema list and schema get,
  `POST /api/v2/apps/declare-schema` (the installer), schema seed and drop,
  backup, and admin. It does not serve a separate record query, mutation,
  key list, file-byte upload, or `GET /api/changes`. Those calls are unknown
  paths. Record reads and writes use `/app/v6/read` and `/app/v6/write`, for every
  database. No other call writes a record or signs a proposal (see Sharing).
- The installer places one schema on the personal database with
  `POST /api/v2/apps/declare-schema`. The same body with a `database` member
  places it in one database this node owns. The app socket does not serve that
  path. An app places a schema with `declare_schema` on `POST /app/v6/x/databases`.

## A field marked as an alternate key

A schema marks a field, and a read names the field. There are no key names,
and an app sends no key value: LastDB computes each record's entry from the
record, on every write, on every device, in the transaction of the write.

The mark is the `key` member of the field's entry in the declaration's
`fields` map, beside its `type`. A stored definition that the node returns
reports the marks in its map `field_keys`.

```
"fields": {
  "state":      { "type": "string",
                  "key": { "alternate_key": { "order_by": [ "severity",
                    { "field": "updated_at", "order": "largest_first" }, "slug" ] } } },
  "symptom":    { "type": "string", "key": { "alternate_key": true } },
  "updated_at": { "type": "date_time", "key": { "sorted": "largest_first" } },
  "severity":   { "type": "integer" },
  "slug":       { "type": "string" } }
```

- `"alternate_key": true` finds records by the field's value.
- `"alternate_key": { "order_by": [...] }` does the same and orders the records
  under one value by other fields, part by part, left to right. A part is a
  field name, or `{ "field": f, "order": "largest_first" }`. At most 8 parts.
- `"sorted": "ascending"` or `"largest_first"` lists every record in the
  field's order. A field is an alternate key or sorted, not both.
- Each part is ordered by its field's type: an `integer` as a number, a
  `date_time` by the instant, a `date` by the day, a `boolean` false before
  true, a `string` as text. Largest first is for `integer`, `date`, `date_time`
  and `boolean`. Records that
  tie on every part come in the order of their primary key.
- A mark names declared fields with a declared type. A `float` or a `number` field
  cannot be a key or an order part; the declaration is refused with that
  reason. A schema has at most 16 keys, marked fields and sorted fields
  together. `record_keys` holds only `primary`: a declaration that sends
  `record_keys.alternates` is refused.
- A record with no value for the marked field or for a part (absent, null or
  empty text) has no entry under that key. The write is not refused. A hash, or
  the parts together, over 1024 bytes also get no entry.
- The mark is not part of the schema's identity. `identity_hash` covers the
  name, the field names, `record_keys` and the file requirement.
  `definition_id` covers those and each field's type, description and version.
  Neither covers the marks, so marking a field does not make a new schema
  definition. `GET /api/v2/schemas?include_definition_ids=true` reports each
  schema's `field_keys` beside its `definition_id`; an install posts a schema
  again when its marks differ from the manifest's.
- The marks of an installed schema can change, whatever records it holds. A
  declaration from the owning namespace or an unattributed owner-socket call
  (without a cross-namespace `X-LastDB-App` header) may mark a field, change a
  mark (its `order_by`, or the direction of `sorted`), or remove a mark on any
  field present in that declaration, while preserving extra fields and marks
  added by other declarations that are absent from it. A cross-namespace
  declaration — on the app socket, or on the owner socket when `X-LastDB-App`
  names an app different from `app_id` — always preserves existing marks, may
  add new sparse marks on unmarked fields (up to the 16-key limit), and is
  refused with HTTP 403 `permission_denied` if it tries to modify or clear an
  existing mark. LastDB fills an added or changed key from the
  records, in the background, and deletes the entries of a removed or changed
  one. Writes during a fill keep the entries of the records they touch correct.
- A read through a key that is being filled waits for the fill, for at most
  10 seconds, and is then refused with HTTP 400, the code `key_filling`
  and the message `alternate key filling; LastDB is computing this key from
  the records, read again`. Read again: the read answers once the fill ends.
  A refusal of the whole request carries `Retry-After: 1`; a refused item of a
  `/app/v6/read` list carries the code only, because the list answers 200.
  Match the code, not the message. Reads through other keys and by
  primary key do not wait. A read through a field whose mark was removed is
  refused as an undeclared key.
- `GET /api/v2/schemas` and `GET /api/v2/schema/<name>` report `key_states` for a
  schema with alternate keys: for each name a read gives in `via`,
  `{ "state": "ready" }`, or `{ "state": "filling", "records_done": 4096,
  "records_total": 120000 }` (`records_total` is absent until the records are
  counted). Nothing is pushed; an app that shows progress reads it again.
- Every device fills on its own: the declaration travels in the database's
  log, and a device fills when it applies it. A device restored from a
  snapshot has the entries the snapshot held, and finishes a fill the
  snapshot was taken in.

A read through a marked field:

```
{ "kind": "key", "schema": "papercuts/Defect", "via": "symptom", "key": { "hash": "abc" } }
{ "kind": "range", "schema": "papercuts/Defect", "via": "state", "range": { "kind": "all", "hash": "open" } }
{ "kind": "range", "schema": "papercuts/Defect", "via": "state", "range": { "kind": "field_prefix", "hash": "open", "prefix": [2] } }
{ "kind": "range", "schema": "papercuts/Defect", "via": "state",
  "range": { "kind": "field_from", "hash": "open", "start": [2], "end": [10] } }
{ "kind": "range", "schema": "papercuts/Defect", "via": "updated_at",
  "range": { "kind": "field_from", "start": ["2026-11-30T00:00:00Z"] }, "limit": 20 }
```

- `hash` is the marked field's value, as text (`"7"`, `"true"`, a time in RFC
  3339). A sorted field takes no `hash`.
- `prefix`, `start` and `end` are lists of typed values, one for each
  `order_by` part from the left: a leading run of whole parts. A sorted field
  has one part, the field itself.
- `prefix` reads the records whose first parts equal the values. `start` is
  included and `end` is not, both in the key's own order (after a
  `largest_first` part, `start` is the larger value). Either may be left out.
- `key` names the hash alone; the parts go in `range`.
- `limit`, `cursor` and `keys_only` work as in every read. The reply holds
  primary keys and records; it does not show the stored entry.

## Place a schema in an owned database

`POST /api/v2/apps/declare-schema` writes the schema into the personal database.
To place that same schema in a named database this node owns, add the
`database` member to the same body. The reply is the same object.

```
POST /api/v2/apps/declare-schema

{ "database": "work", "app_id": "social", "schema": { "name": "social/Comment",
  "record_keys": { "primary": { "kind": "hash" } },
  "fields": {
    "id":   { "type": "string", "description": "comment id", "version": 1 },
    "text": { "type": "string", "description": "comment text", "version": 1 } } } }
```

`schema` is the declaration. `fields` maps each field name to an object with
a required `type` and optional `key` (the field's alternate-key or sort mark),
`description`, `classifications` (a list), `interest_category`, and `version`
(1 when omitted). A `type` is one of `string`, `integer`, `float`, `number`,
`boolean`, `null`, `any`, `date` and `date_time`, or a one-key object:
`{"array": T}`, `{"map": T}` (any keys, values of type T),
`{"object": {"name": T, ...}}` or `{"one_of": [T, ...]}`. Beside `fields`, a declaration has `name`, `record_keys`
(required), and optional `descriptive_name`, `purpose_statement`, and
`file_required`. The layout follows `record_keys.primary.kind`. The node
computes the field hashes and the schema id. Any other member, such as the old
`schema_type`, a `fields` list, or a `field_types` map, is refused.

`intent` defaults to `catalog_sync`. `retention`, when present, sits beside
`schema`, not inside it. A name that already contains a namespace is declared
under that namespace, and the namespace has to match `app_id`. A bare name is
declared under `app_id`.

```
200
{ "app_id": "social", "namespace": "social",
  "schema": "social/Comment", "schema_name": "social/Comment",
  "descriptive_name": "Comment", "canonical": "social/Comment",
  "identity_hash": "<hash>", "definition_id": "<portable id>",
  "resolution": "register", "bind_eligible": true }
```

`descriptive_name` is the local name when the request omits it. `identity_hash`
and `definition_id` reflect the resulting installed or merged Schema in the
database. `resolution` is `reuse` when the installed Schema superset already
satisfies the declaration and no change was written to the store. `retention` is
present only when the request declared one and the retention step finished.

Schema declarations follow a two-level model — **Declaration (by hash,
`definition_id`) → Schema superset (by name)**:

- A **Declaration** is one app's exact, immutable view of the fields and sparse
  key marks it knows how to read or write.
- A **Schema** (identified by name, e.g. `brain/Note`) is the database's live
  catalog — the monotonic superset of every compatible Declaration placed under
  that name:
  - **Immutable core (HTTP 409 on mismatch):** `owner_app_id`,
    `descriptive_name`, `file_required`, primary key shape
    (`record_keys.primary`), types of overlapping fields (except `any` narrowing
    to a concrete type), and conflicting non-empty field descriptions
    (omitting an optional description on an already-installed field preserves
    the installed description).
  - **Additive field union:** overlapping or disjoint field declarations under
    the same name merge into the union of fields and field metadata, keeping
    existing metadata for already-installed fields.
  - **No-op `reuse`:** when the installed Schema superset already contains every
    field (with matching type) and every key mark in the incoming Declaration
    and no removal or edit is requested by the same-namespace app or owner, the
    node returns `resolution: "reuse"` without rewriting the store.
  - **Sparse key marks and namespace control:** alternate keys and sorted
    marks are sparse (records missing an indexed field simply have no index
    entry). Cross-namespace callers — on `apps.sock`, or on `owner.sock` when
    the optional `X-LastDB-App` header names an app different from `app_id` —
    always preserve existing marks, may add new sparse marks on
    unmarked fields (up to the 16-key limit), and are refused with HTTP 403
    when attempting to modify or clear an already-installed mark or
    configure `retention`. Same-namespace callers and unattributed owner-socket
    calls (without a cross-namespace `X-LastDB-App` header) retain full control
    over key marks (and `retention`) on fields present in their Declaration
    while preserving extra fields and marks from other declarations that are
    absent from it.

- `database` is the id or the name of a database of this node. The schema is
  stored in that database, and its log records the schema with kind `schema`,
  signed on this node's own stream.
- The call is owner-only: it is served on databases this node owns (the birth
  owner, `WritePath::Direct`, or a local store with no signed log). A member
  with a `write` grant may write records directly on its own stream, not change
  schemas. Where this node is not the owner, the answer is 403 with the message
  `this node's key may not change the schemas of this database`. An id this node
  does not know answers 404 and the body is `database is not registered on this node`.
  Without `database` the call places the schema in the personal database.
- A registered app that sends this path to the app socket gets `not_found`
  and the message `the app socket serves only the app API`.
- `POST /api/v2/schemas/declare` and every `/api/v2/databases/{id}/...` path of a
  schema or store route are not routes.

### Request counts

`GET /api/v2/ops` on the owner socket returns the requests completed since the
node started. The app socket answers `not_found` for this route. The counts
are in memory. They start at zero when the node starts. Once a minute the
daemon also appends the change to the ops history (below); a backup does not
include either.

`lastdb ops` prints the same counts as aligned text, sorted by total time.
`--by-count` sorts by request count. `--json` prints the route's JSON on
stdout and nothing else.

One call row is one caller and one route. On the app socket the caller is
the app id from `X-LastDB-App`. On the owner socket the caller is `owner`,
and the row includes `X-LastDB-Client` when the request sent one. A served
route is its path. A database id in that path is `{database}` and a schema
name is `{schema}`. A path the node does not serve is kept as sent, cut at
64 bytes on a character boundary. The row holds the request count, total
time, slowest request, item count, and refused requests by error code. A
read counts the reads in the list, a write counts the mutations, and any
other request counts as one item.

The schema table counts `/app/v6/read` and `/app/v6/write` only, by caller, schema,
and read or write. Each schema named in the request receives that request's
whole time, once. The item count is the number of list entries for that schema.

The call table holds at most 256 rows. The next new key counts on caller
`{overflow}`, an empty client, and route `other`. The schema table holds at
most 256 rows. The next new key counts on caller `{overflow}`, an empty
client, schema `{overflow}`, and op `read`. One request contributes at most
8 schema names; further names in that request count on schema `{overflow}`
for that caller and that read or write. At most 32 distinct unknown paths
are kept. A further unknown path keeps its caller and uses route `other`.
A schema name longer than 128 bytes is omitted. The item still counts on
the call. `{overflow}` and `other` are ordinary keys, so a real caller,
schema, or path with that name shares the row.

`write_phases` splits the handler time of every committed `/app/v6/write`, from
either socket, into phases that follow one another. It holds `writes` (the
count) and `phases`, a list in this order with `total_ns` and `slowest_ns` for
each:

- `parse`: reading the JSON body.
- `prepare`: checks, schema names, the old record of a delete, field
  validation, and the wait for a shared database's write lock.
- `lock_wait`: the wait for the store's write gates.
- `read_and_stage`: under the gate, reading the old records, checking
  conditions, signing the spool entry, and staging the batch.
- `commit`: the commit log write and its ordered flush, until the commit that
  holds the batch completes.
- `after_commit`: work after the commit and before the reply, such as waking
  the sync loop or signing a shared database's entries.
- `handler`: the whole handler, the sum of the phases above.

Parts of a phase follow it in the list, named `<phase>.<part>`. They split
that phase and are not part of the sum. Time that no part names is the rest of
the phase.

- `read_and_stage.capture`: taking the read view of the write.
- `read_and_stage.old_records`: reading the old records and checking the
  conditions.
- `read_and_stage.stamps`: the local replay head, the author clocks, the
  field stamps, and the changes list entry. The trim of the oldest changes list
  entry is a delete without a read. Each store namespace's registry row is
  read until the store knows it is committed, not once per write.
- `read_and_stage.spool_entry`: encoding and signing the spool entry of a
  captured write. The spool is the cloud log: it exists only to send this
  device's signed stream to the cloud, and the node does not read it back. The
  mutation id is new by construction (a fresh id from the node, or for a schema
  change its author millisecond), so no stored id is read; the step checks the
  id format and repeats inside the batch only.
- `read_and_stage.stage`: staging the new records and their alternate
  entries.
- `commit.queue`: the space and queue checks, the mutation id check against
  the queued writes in memory, and joining the commit queue. It reads no
  stored id.
- `commit.turn_wait`: until the queue turn that commits the write holds both
  gates. Another commit, such as a spool confirmation of the sync loop, runs
  first here.
- `commit.spool_records`: preparing the cloud log records of the captured
  writes. It reads no stored id.
- `commit.log_flush`: the commit log append and its ordered flush.
- `commit.install`: publishing the spool head, the read view, and the
  metadata.
- `commit.deliver`: post-commit work of the writes in the same turn.
- `commit.wake`: from the end of the turn until the write runs again.

A request's time in the call table also holds the wait for a socket worker
and the reply. `slowest_ns` is the slowest value of that one phase. `lastdb
ops` prints the phases as a third table with the mean for each.

#### Ops history

The daemon keeps its own request history, so a window can span restarts and
upgrades. Once a minute, and once more when it stops, it appends one JSON
line to `<home>/ops-history/ops-<unix seconds>.jsonl`, where the number is the
time the file started. A line holds the requests completed since the line
before, not running totals:

- `ts` (unix seconds), `pid`, `start_ts` (the daemon's start), `uptime_secs`,
  `build`, and `interval_secs`, the time since the line before, or since the
  daemon started for its first line.
- `calls` and `schemas` in the shape of `GET /api/v2/ops`, only the rows with a
  new request. A call row's `slowest_ns` is the slowest request in that
  interval.
- `write_phases` in the shape of `GET /api/v2/ops`, with the slowest value of
  each phase in that interval, or null when no write committed.
- `commit_log`: `flushes` and `flush_micros` in the interval, and
  `memory_commits` and `memory_bytes` at the time of the line. Null when the
  store has no commit log. It is the commit log of the default database.
- `databases`: the same `commit_log` object for every open database, by id.

A file holds at most one UTC day and 4 MiB. When a file starts, the daemon
first removes each file whose data is older than 14 days, then the oldest
files until the folder holds at most 64 MiB with room for the new file. The
daemon holds one open file and no lines in memory. The files are diagnostic:
they are written without a flush to the drive, so a power cut or a crash can
lose the last minutes. They are not records and they are outside `data/`. A
snapshot names only the store's own files, so no backup, snapshot, or upload
includes them.

`lastdb ops --since <duration>` reads the history files of the node home
directly, so it works while the daemon is stopped. The duration is a count
and a unit: `s`, `m`, `h`, or `d`, for example `10m`, `24h`, or `7d`. It sums
the lines written in that window, across restarts, and prints the window it
covers (a line covers the minute before it), the call table with a mean
column (total over count), the schema table, the write phase table, and the
commit log. `slowest` is the slowest single request in the window's lines.
`--by-count` sorts as for `lastdb ops`. `--json` prints the sum: a `window`
object (`since_ms`, `from_ms`, `to_ms`, `lines`, `daemons`, `builds`,
`skipped_lines`, `skipped_files`), `calls` with `mean_ns`, `schemas`,
`write_phases`, and `commit_log` with `mean_flush_micros`,
`max_memory_commits`, and `max_memory_bytes`. `GET /api/v2/ops` does not take a
window.

## Sharing

A database that is shared is written with the one write call, `POST /app/v6/write`,
by every node that holds it (see [Write](#write)). The node asks what the grants
of the database let its own key do. A key that may write directly applies the
write. A key that may only propose signs a proposal, and the answer is `pending`.
A key that may do neither is refused. No call exists for one kind of database:
`POST /api/v2/databases/{id}/submissions`, `POST /api/v2/databases/{id}/change`,
`POST /api/v2/databases/{id}/submissions/status` and the `databases` actions
`submit`, `change` and `submission_status` do not exist, and a node keeps no sharing spec.

```
POST /app/v6/x/databases
{ "action": "write_status", "database": "<id>", "mutation_id": "<uuid>" }
```

A 200 reply has this shape.

<!-- contract: DatabasesStatusReply -->
```json
{ "mutation_id": "0b6f5a0e-7f43-4c1e-9d8a-2c7d4e9b1f00", "status": "pending" }
```

- This is the one status call of a write that waits, for any database of the
  node, on the app socket and the owner socket alike. Its
  answer is `pending`, `published`, `not_accepted`, or `unknown`: `unknown`
  means this node signed no write that waits under that id (a write the node
  applied itself does not wait).
- The id is the `mutation_id` of the `pending` answer: the `Idempotency-Key`
  of the write (one non-nil lowercase UUID), or the id the node made.
  Repeating a write with the same key and the same mutation returns the same
  `submission_seq`; the same key with another mutation is `409`.
- A node that may decide a proposal decides each one once, in the order the
  proposer signed them. The proposer's own store changes once that entry
  arrives. The rule a decision follows, and the same rule this node runs
  before it signs, are under [databases](#databases).
- When this node does not yet hold the birth of the database or cannot confirm
  the local log write, the write answers `503` with `Retry-After`. Retry after
  the delay.

## The launcher

Every managed app declares LastDB `"access"` and is started by the launcher, not
directly.

- The installer points each of the app's command links at the `lastdb` command.
  Called under the app's command name, `lastdb` finds the app that owns the
  name and starts it. `lastdb app run <app> <command> [args]` does the same by name.
- The variables the launcher sets are the `LaunchEnvironment` type of the contract
  (`x-lastdb-launcher-environment` in the app document), and the launcher sets them
  from a value of that type: `LASTDB_HOME`, `LASTDB_SOCKET_PATH`, `LASTDB_APP`,
  `LASTDB_APP_DATA` and `TMPDIR` always; `LASTDB_LAUNCHER_SOCKET_PATH` and
  `LASTDB_LAUNCHER_DIR` for an app that declares `app_bind`;
  `LASTDB_BOUND_APP_SOCKETS` for an app with dependencies; `LASTDB_IN_APP_SANDBOX`
  inside the sandbox.
- The launcher asks `POST /api/v2/apps/bind` on `owner.sock` for a per-app
  capability socket outside the home (`/tmp/lastdb-app-<uuid>/<N>`, plus any
  restricted dependency sockets in `LASTDB_BOUND_APP_SOCKETS`) and starts the
  app's program with `LASTDB_SOCKET_PATH` set to that socket and `LASTDB_APP`
  set to the app id in the installed receipt. When `--db` is not passed and the
  node is down, does not serve `POST /api/v2/apps/bind`, or has not registered the
  app, the launcher sets `LASTDB_SOCKET_PATH` to
  `<LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock` (never falling back to
  `<home>/apps.sock`) so the program still starts without granting access to
  `<home>`. `POST /api/v2/apps/register`
  answers with that same id: the node returns the `app` it was sent, and install
  sends the receipt's app id. All lifecycle steps receive `LASTDB_APP_ID`,
  `LASTDB_APP_SOURCE_DIR`, `LASTDB_APP_SHA` (the listed commit), and
  `LASTDB_HOME` / `LASTDB_DATA_DIR` set to a disposable `/tmp/lastdb-probe-<uuid>`
  directory; registered lifecycle steps (`probe`, `post_install`) also receive
  `LASTDB_APP` and the bound external capability socket (with `LASTDB_SOCKET_PATH`
  unset inside macOS `sandbox-exec` when `lastdbd` is down, and
  `/tmp/lastdb-probe-<uuid>/owner.sock` symlinked to the bound socket when bound),
  while `prepare` and `uninstall` receive no LastDB socket. Background registry
  polling and quiet status or
  revocation step runs capture step stdout and stderr into
  `<apps root>/<app>/last-steps.log` (cleared before a pass that finds it over
  1 MiB, reporting trailing lines on failure). A registry tarball or
  `--from-checkout` install has no git history; LastDB plants a detached-HEAD
  stub so `git rev-parse HEAD` still returns that commit.
- On activation, and on rollback, the installer registers that version's
  access, so a process that is already running is served under the new lists
  at once. If activation fails and the previous version is restored, the
  previous access is registered again. When a person runs `lastdb app install
  <app>` or `lastdb app upgrade <app>` and that version is already active, the
  installer registers that access again. The registry poll does not.
- A node that holds no grant for the app refuses its calls with `the app
  socket needs a registered app`. While the app is still installed, `lastdb app
  install <app>`, `lastdb app upgrade <app>`, or a rollback registers the grant
  again. The registry poll does not. The launcher does not register.
- `lastdb app remove <app>` removes an installed app. It asks the node to drop
  that app's grant (`POST /api/v2/apps/unregister`), then removes the command
  links this app installed, every version directory, the `current` and
  `previous` links, and the install receipt. It also removes `rejected-source`,
  `last-checked`, and a leftover staging directory under the app root. A
  command link is removed only when it is a symlink that points at the `lastdb`
  launcher and this app lists that command, or when the symlink points inside
  this app's directory. A regular file is left in place. A symlink that points
  somewhere else is left in place.
- Schemas and records are not deleted. They stay readable by the owner and by
  any app whose access lists those schemas. There is no flag that deletes
  schemas or records. The data folder `<apps root>/<app>/data` stays unless
  `--delete-data` is given. That flag removes only that folder.
- An app that is not installed is an error. When the files are already gone
  and the node still holds the grant, running the command again drops that
  grant and succeeds. `--delete-data` on that later run does not remove the
  data folder. If the node is not running, the files are still removed and the
  command says the grant was not. Run `lastdb app remove <app>` again when the
  node is up. No stored grant is success.
- An installed app keeps its publisher key unless a verified, unrevoked signed
  key-rotation chain (`lastdb app rotate-key`) connects the receipt's key to the
  new listing's key. Without such a rotation path, an install or upgrade over
  that receipt is refused when the new listing carries a different key. The
  refusal names the new key and the command to run. The owner of the machine
  accepts an unrotated key change with
  `lastdb app upgrade <app> --accept-publisher <key>` (`lastdb app install <app>`
  takes the same flag). The value must equal the `publisher_key` of the new
  listing exactly; another value is refused and nothing changes. Every other
  check still applies: the pinned registry key, the list signature, the
  publisher signature over the entry, the app id, the source and the install
  consent. The new receipt records the new key, so a later upgrade needs no
  flag. The flag takes exactly one app, is refused with `--all`, and is never
  read from the environment. The registry poll never passes it, so an unattended
  machine accepts a changed key only through a verified, unrevoked key-rotation
  chain.
- `lastdb app upgrade --all` walks installed apps only. Installed means
  `<apps root>/<app>/current/lastdb-app-install.json` is a file. Remove deletes
  that link and the receipt, so the registry poll does not install the app
  again. Pruning a version directory that is neither current nor previous still
  does not drop the grant. Remove does.
- `post_install` is the step that runs after activation. The receipt does not
  record what those steps started. An app can declare an `uninstall` step list
  in `lastdb-app.json`, in the same form as `post_install`.
  When a retained version that was not installed with `--inactive` has
  `post_install` steps, remove runs the `uninstall` list of the newest such
  version once, before it drops the grant or deletes a command link or a
  version. That list must stop what every retained version's `post_install`
  started, and it must succeed when there is nothing left to stop. A failed
  step stops the removal, and the app stays installed. The result carries
  `uninstall_ran`, the sha and the step argv that ran. An empty list is not
  part of the install hash, so adding the field changes no existing hash; a
  non-empty list is, so the owner sees it at first install. An upgrade that
  adds or changes it applies without a question.
- Without an `uninstall` list, remove refuses such an app. The error names
  each version and the step's argv, and the app stays installed. The owner can
  state that those steps' services are stopped with `lastdb app remove <app>
  --post-install-stopped`. The command does not check the
  statement, and it does not guess a stop command or run `uninstall`. With the
  flag the removal is the same as for any other app. The result carries
  `post_install_stopped` and `post_install_steps_covered`, the sha and the
  step argv of each version the statement covered. An `--inactive` install did
  not run `post_install`, so those steps do not block removal. `prepare` runs
  inside the source tree and is not treated as a service step.
- An app can declare background followers in `install.background`:
  `[{"command": "<one of the app's link commands>", "args": [...]}]`,
  at most 4, each with at most 32 arguments. A non-empty list is part of the
  install hash; an empty list is not serialized, so existing install hashes
  stay the same. An upgrade that adds or changes followers applies without a
  question. `lastdbd` keeps one `lastdb app supervise` process (from the
  same program folder) running in its own process group. Every 5 seconds the
  supervisor reads the installed receipts and runs each follower of every
  active app as `lastdb app run <app> <command> <args>`, so a follower gets the
  same sandbox, dependencies and app socket as any launch, and the socket lives
  as long as the follower. A follower that exits starts again after 1 second,
  doubling to 5 minutes (at once after a run of 10 minutes or more). A new
  installed version replaces it; remove or `--inactive` stops it. When the node
  stops, the process group gets SIGTERM, then SIGKILL after 3 seconds. Output
  goes to `<home>/logs/app-followers/` (`supervisor.log` and
  `<app>.<command>.log`). A `lastdb` older than this change rejects a manifest
  with `background`, so publish such a version only after a LastDB release
  that knows the field.
- The declaration exists to record which app uses which schema. The
  node serves an app only the schemas it declared, so the
  record stays true. On macOS, unless the process already runs inside an outer
  Seatbelt profile (`sandbox_check`) or `LASTDB_DISABLE_APP_SANDBOX=1` is set,
  `lastdb` always wraps launches and lifecycle steps (`prepare`, `probe`,
  `post_install`, `uninstall`) in `/usr/bin/sandbox-exec` with a minimal
  deny-only `(allow default)` Seatbelt profile (`LASTDB_IN_APP_SANDBOX=1`), even
  when `lastdbd` is down. Compilers, runtimes, network access, `/tmp`, and user
  workspace files work normally; all `<home>` (and `~/.lastdb`) file reads,
  writes, and Unix-socket connections are denied (except `<home>` directory
  metadata and `<home>/current` -> `<home>/programs/...` so the `lastdb` CLI
  binary can execute), along with other apps' `/tmp/lastdb-app-*` and
  `/tmp/lastdb-launched-*` sockets, `<apps root>/private-lists.json` (and
  `private-lists.lock`), sibling `<apps root>/<other>/data` folders (unless the
  app declares `app_bind`; the data folder of a declared dependency is
  allowed), writes under `<apps root>` outside approved writable
  directories (`<app_data>`, staging `source` during `prepare`, `last-steps.log`),
  and writes to user persistence locations (`~/Library/LaunchAgents`,
  `~/Library/Application Support`, `~/.local/bin`,
  `$XDG_STATE_HOME/lastdb-app-registry`, `~/.config/lastdb`). On other platforms,
  or when already running inside an outer Seatbelt profile, no outer
  `sandbox-exec` wrapper is applied.
- The launcher creates the app's own data folder, `<apps root>/<app>/data`,
  and its `tmp` directory. It names that folder in `LASTDB_APP_DATA`. `TMPDIR`
  points at `tmp`. The grant's `data` is this same folder, stored when the
  installer registers the app. The node stores its canonical path. The folder
  sits beside the version directories, so an upgrade or a later launch does
  not move it. An app keeps its config and state there by convention.
- Every managed app requires an `"access"` declaration; install and launch refuse
  a manifest or listing without one.
- A command name belongs to one installed app. Install refuses a name that
  another installed app lists, and refuses to replace a path in `~/.local/bin`
  that this app did not install. A command name is a plain file name of at most
  64 bytes. When two restricted apps list one name, the launcher starts neither.
- A program the owner starts by hand is not restricted. Only managed apps are.

## Not built yet

- A limit on which databases an app may name.
- `keys_only` still loads the records on the node; it only leaves them out of the reply.

## Opaque mailbox extension

An app declaring `mailbox` can call `POST /app/v6/x/mailbox`. This permission is
independent of record and database administration grants. The API transports
opaque application messages; invitation policy belongs to People.
Mailbox is on by default; an explicit home or process opt-out also refuses
this API. An app permission never overrides that setting.

- `identity` returns `signer` (this node's public signing key), `encryption_key`, `stream` (this device's stream id) and `environment`.
- `sign` takes `purpose` and JSON `payload`, returning a base64 `statement`.
  `verify` takes that statement and purpose and returns its `signer` and payload.
  Signatures use the fixed `lastdb-app-mailbox-v1` domain and include the calling
  app id. A signed app label does not certify which remote executable ran.
- `seal` takes `header`, `recipient_key` and base64 `plaintext`; `open` takes
  base64 `object`. Both return base64 bytes. Header `issued_at_ms` is a canonical
  decimal string. Authenticated plaintext includes the app id; another app
  cannot obtain the plaintext through this API. No private node key is returned.
- `register_voucher` takes `voucher_hash`, `address`, `ends_at_ms` and requires
  the node's connected paid account. It grants one bounded transport upload.
- `upload` takes base64 `object` and optional `voucher`; `fetch` takes `kind`
  (`mailbox` or `deliver`) and `address`. Voucher uploads and fetch may specify
  `environment` (`prod` or configured `dev`); arbitrary endpoint URLs are refused.
  An explicit environment on a paid operation must match the connected account;
  it cannot redirect that account's upload or voucher registration.
  Fetch returns base64 `object` or null. Upload returns `key`, `blob_id` (the SHA-256 of the stored bytes), `size`.
  Retrying the exact sealed object succeeds when the immutable address already
  holds those bytes. A different object conflicts; temporarily unavailable
  public confirmation remains retryable.

A success reply is the reply type of the action. Refusals use the normal app API error
shape. App-scoped signing cannot sign ordinary grants or database control entries.

The `databases` grant action accepts `Idempotency-Key`. Repeating the same key
and exact grant parameters returns its original acknowledgement, including its
original end and signed-entry identity. Changing parameters returns conflict.
The retry identity is scoped to the app and database and commits with the grant.
This acknowledgement confirms the local durable signed-log entry and wakes
publication. A receiver becomes ready only after it verifies and materializes
the published log; an app must wait for that state before reporting a join complete.
For example, a `grant` acknowledgement contains these fields.

<!-- contract: DatabasesGrantReply -->
```json
{
  "database": "notes",
  "entry_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "seq": 12,
  "role": "read",
  "until_ms": 1800000000000,
  "period_ms": 86400000
}
```

The `publication_status` action takes `database`, `entry_id`, and `seq`
from the grant acknowledgement and returns `entry_id`, `seq`, and
`status: "pending" | "published"` beside that grant's original role and deadline
fields. Ordinary grant acknowledgements omit `status`. It point-reads that exact grant's durable
metadata, verifies this node/device/sequence, and checks the identity-bound
durable relay upload checkpoint. The grant stays `pending` until the relay holds the first
snapshot of the database and has confirmed the grant. It makes no cloud request. Unknown hashes,
another device's grant, and mismatched sequences are refused with 404.

A published grant reply includes `status`, alongside the original grant fields.

<!-- contract: DatabasesGrantReply -->
```json
{
  "database": "notes",
  "entry_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "seq": 12,
  "role": "read",
  "until_ms": 1800000000000,
  "period_ms": 86400000,
  "status": "published"
}
```

## Discover optional operations

Check the exact app API with `GET /app/v6/version` first. Within that version,
`GET /app/v6/features` returns an `operations` array of OpenAPI operation IDs.
Ignore unfamiliar IDs. An older API 5 node can return 404 for discovery.
Use only the baseline operations in that case. Other errors still need handling.
The list describes what the node implements. Each call still needs its own grants.

For operations with multiple actions, a node can also report an `actions`
map. Its keys are operation IDs and its values are sorted lists of action
names. For example, `features.actions?.databases?.includes('publication_status')`
checks whether a TypeScript client can ask this node for a grant's publication
status. Both the list and the API reference come from the same action tables.

On an earlier App API 6 node the map may be absent. Keep using the original
API 6 actions you already rely on. Only offer a newer action when the node
lists it. Support is separate from the app's permission to use it.

The optional `request_options` map lists supported optional request fields by
operation ID. For example, `request_options.read` can list `via` for key and
range reads, and `request_options.write` can list `inline_file` for create
and replace mutations. Check the request form in the contract as well.
An absent map, operation or field means support has not been established.
Only send an option that requires negotiation after the node advertises it.
If discovery returns 404 on an older node, use baseline requests without
the option. Handle other errors normally. An advertised option still requires
the appropriate grant.

The TypeScript SDK provides `requireRequestOption` for callers that need
this check. After `checkVersion()`, pass the reply from `appFeatures()`,
the operation ID and the field name. The helper throws if support is not
advertised. Existing baseline calls continue to work without discovery.

An optional operation gets its own route and reply type. Keep existing request
and reply shapes closed and unchanged so installed clients continue to work.
Only migration clients translate paths for older nodes, using the namespace
history in `scripts/app_namespace.json`.

## Python apps

From a pinned LastDB checkout, run
`python3 scripts/ci/python_sdk_gen.py --write --output /path/to/lastdb_app_python.py`.
Ship the generated module with the app. Use Python 3.9 or newer and repeat
the command with `--check` in CI. Call `connect_app(app_id=...)` to default to the app socket, then
`client.check_version()` and `client.call(operation_id, request=...)`.
The client validates requests, status codes and replies against the snapshot.
For example, `client.update(schema="notes/Note", current=row, set={"title": "Plan"}, remove=["color"])`
edits the complete row from a read. Python record integers must fit a signed
or unsigned 64-bit integer. The SDK rejects larger integers and non-finite
numbers even inside arrays and objects. Individual fields can have tighter
limits. Use strings for large identifiers shared with JavaScript.
Use `status, reply = client.call_with_status("write", request)` when the outcome
matters. HTTP 200 confirms the write. HTTP 202 means the node submitted a
proposal. Check its outcome with the `write_status` action before reporting it
as committed. Both call methods raise `ApiError` on a declared refusal.
If no app ID is supplied, the Python client reads `LASTDB_APP`. An explicit
empty string suppresses that fallback for owner operations on the owner socket.
It does not change permissions or the identity of a bound socket.
