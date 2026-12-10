# @lastdb/app-sdk

The runtime SDK for LastDB apps. A dependency-free TypeScript client over a
node's Unix socket.

App API calls are `read`, `write`, `app_bind`, `changes`, `databases`, and `mailbox`. Those shapes
are defined in `contracts/lastdb_api` (`contracts/snapshots/lastdb-app-api.openapi.json`).
The TypeScript types are generated from that contract.

On the app socket, `listSchemas()`, `getSchema()`, and `resolveSchema()` route
through `POST /v1/x/databases` (`action: 'schemas'`, which works under schema
read grants without the `databases` extension), and `listDatabases()`,
`createDatabase()`, and `getWriteStatus()` route through `POST /v1/x/databases`
(`action: 'list'`, `'create'`, and `'write_status'`). `GET /api/version` (`version`,
`requireApiVersion`) is served on `owner.sock` and bound per-app capability sockets
(`/tmp/lastdb-app-<uuid>/<N>`), though not shared `apps.sock`. The owner socket also
serves `autoIdentity` and the `/api/*` catalog routes.
`LASTDB_SDK_API_VERSION` and `LASTDB_MIN_SUPPORTED_API_VERSION`
are generated from the node source.

## Install

For a new app, start with [Build and publish a LastDB app](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md).
For an existing app, install the exact version from npm and commit the lockfile.

```bash
bun add --exact @lastdb/app-sdk@0.29.1
```

See the [SDK release runbook](https://github.com/EdgeVector/lastdb/blob/main/docs/runbooks/app-sdk-release.md)
for how the package is built and released.

## Schema design

Before you wire reads and writes, design the app's schemas with the built-in
advisor:

```sh
lastdb app new my-app
lastdb app review lastdb-app.json --env prod
lastdb app plan examples/schema-advisor/issue.json --id issue_id \
  --ordered project_id issue_created_at --env prod
lastdb app recommend examples/schema-advisor/issue.json \
  --queries examples/schema-advisor/issue-queries.json --env prod
```

`lastdb app review` fetches and verifies the signed registry rank file (falling
back to offline built-in vocabulary advice if the rank file cannot be reached),
then reviews field names and types against the canonical vocabulary. Put the
resulting declaration in `lastdb-app.json`. Publish prints the same advice as
warnings; it never blocks on them.

## Quickstart

```ts
import { connect } from '@lastdb/app-sdk';

// Uses explicit socketPath when passed, else discovers LASTDB_SOCKET_PATH ->
// FOLDDB_SOCKET_PATH -> the owner socket inside LASTDB_HOME (defaults to ~/.lastdb).
const db = await connect({ appId: 'my-app' });

await db.write([
  {
    schema: 'my-app/Concept',
    op: 'create',
    key: { hash: 'c1' },
    record: { id: 'c1', title: 'hello' },
  },
]);

const [page] = await db.read([
  { schema: 'my-app/Concept', key: { hash: 'c1' } },
]);
if (page !== undefined && 'records' in page) {
  console.log(page.records[0]);
}
```

For synchronous setup when the caller has already resolved `socketPath`, use
`ownerClient`:

```ts
import { ownerClient, LASTDB_SDK_API_VERSION } from '@lastdb/app-sdk';

const db = ownerClient({
  appId: 'my-app',
  socketPath: '/Users/me/.lastdb/owner.sock',
});
await db.requireApiVersion(LASTDB_SDK_API_VERSION);
```

## Run a local org

From your app directory:

```sh
lastdb dev up --preset org
lastdb dev status
lastdb dev exec writer -- npm run dev -- --port 3001
lastdb dev exec reader -- npm run dev -- --port 3002
```

The org uses the preset from your installed People source when available. On a fresh installation the CLI fetches its pinned People revision with Git once.
For a checkout use `lastdb dev up --preset org --people-source /path/to/people`.
The owner, writer, contributor and reader are real nodes. Each gets a fresh
identity, its own home and app state, and uses the CLI's bundled loopback relay.
Python 3 is required. Once People is available, setup and sync run locally.

Run one app in each terminal. The ordinary `connect({appId})` selects that
terminal's node. Use `process.env.LASTDB_DEV_DATABASE_ID` as the `database`
on each read and write. There is no global change of active identity.
A `writer` holds a `write` grant and writes directly as `applied` on its own
stream. Use `lastdb dev stop owner` to see a `contributor`'s (`submit`)
proposal stay `pending`, then `lastdb dev start owner` to let the owner decide
it. A reader sees a published change after sync. `exec` fails for a stopped node.

`lastdb dev down` stops the processes. Run `lastdb dev up` in the same working
directory to resume the same nodes, database and relay. `lastdb dev up` in a
new session creates a single owner. Add `--session NAME` before the subcommand
to operate a second session from the same directory.

### Scripts and CI

`lastdb dev` never prompts and needs no terminal. It exits 0 on success, 1 with
`lastdb dev: <reason>` on stderr on failure, and 2 for a usage error. `exec` exits
with the status of its command.

- `lastdb dev up [--preset single|org] [--json]` creates the session, or resumes
  it when one exists in this directory and `--session` (the same nodes, database and
  relay, with their data). It prints `Created` or `Resumed`; `--json` adds
  `"action": "created"` or `"resumed"`. A different preset for an existing session is an error.
- `lastdb dev status --json` reports the facts a script needs. Paths come from the
  running build's own `lastdb status --json`, so a script never builds them:

  ```json
  {"session": "default", "directory": "...", "preset": "single", "database": "<id>",
   "relay": {"kind": "local", "url": "http://127.0.0.1:PORT", "running": true},
   "nodes": [{"name": "owner", "role": "owner", "home": "...", "socket": "...owner socket...",
              "app_socket": "...app socket...", "database": "<id>", "default_database": "<id>",
              "running": true, "ready": true, "build": "<version>"}]}
  ```

  `database` is the org database of an org session, otherwise the node's default database.
  A stopped node still reports its paths, with `ready: false` and `build: null`.
- `lastdb dev install NODE DIR` installs an app from a checkout (a directory with `lastdb-app.json`) on a node.
  It places the schemas the manifest declares and registers the access the manifest declares: the same two steps
  the registry installer takes (`lastdb app dev-install`, which refuses to run outside a dev session). Nothing is
  signed or listed, so no registry or signature check is involved or weakened. The manifest must declare `access`.
- `lastdb dev exec --as-app APP NODE -- COMMAND` runs a command as that installed app: `LASTDB_SOCKET_PATH` is the
  node's app socket, with `LASTDB_APP`, `LASTDB_APP_DATA` and `TMPDIR` set as the app launcher sets them. The app socket
  serves only an app the node has a grant for, and only the schemas of that grant. To compare two versions of
  an app, use two sessions (`--session before`, `--session after`) or two nodes of an org session, each with its own
  checkout; one node holds one version of an app.
- `lastdb dev up --env dev` makes the session sync through the LastDB Cloud DEV relay and not the loopback relay.
  Each node enrolls its own fresh identity as a new DEV account with `lastdb cloud connect --dev` (the node
  restarts if the command asks it to), so every node is its own account. `--env prod` is refused for a session.
  `status --json` then reports `relay.kind` `cloud-dev`, the relay URL the node's saved credentials name, and each
  node's `account`. These accounts are unpaid: they carry personal sync and org sharing, but a developer API key
  (publishing to the registry) needs a paid DEV account, which `lastdb dev` does not make. `down --delete` removes the
  homes, which holds the only copy of each node key, so the accounts cannot be used again. LastDB Cloud DEV offers no
  account deletion route, so the relay data expires on the relay's own retention.
  `--env dev --preset org` starts, but People's `db accept` then answers 404 (this database is not open on this node)
  on the accepting node, so a second node's read through DEV is not yet proven.
- `lastdb dev down --delete` stops the session and removes its directory: the node homes,
  the relay and the app state, which are all it created. It refuses a directory that is not a
  session directory of this working directory, or one that holds files no session recorded.
  A People checkout passed with `--people-source` is never touched. With no session it
  prints `No session here.` and exits 0, so a cleanup step can always call it.

## Named databases

`listDatabases` reads `GET /api/databases` on the owner socket and `POST /v1/x/databases`
(`action: 'list'`) on an app socket: every database of the node, one row
each. A row says what this node's key may do there (`may`: `read`, `write`,
`propose`, `attach_files`, `grant`, `snapshot`, `cleanup`), the role the birth
and the grants give it (`role`), and whether a call that names no database
reaches it (`default`). It names no kind of database. `createDatabase` calls
`POST /api/databases` on the owner socket and `POST /v1/x/databases` (`action: 'create'`)
on an app socket. Every database is made the same way. `databaseId` joins a database
that another device of the same owner created; its writes answer 503
`birth_pending` until the birth arrives from the relay. A node keeps no sharing spec, so
there is no `bindDatabaseSpec`, and a row has no `sharingMode` or `spec`. `select` returns a new
client bound to one database ID or alias without mutating the existing client.
That selection is the database for schema list, schema get, and `getWriteStatus`.

`read`, `write`, and `changes` do not copy it. Name the database with the
`database` field on each item. Omit `database` to address the default database.

```ts
const root = await connect({ appId: 'photos' });
const created = await root.createDatabase({ name: 'photo-drafts' });
const drafts = root.select(created.id);
const same = await connect({ appId: 'photos', databaseId: created.name ?? created.id });
const [album] = await root.read([
  { database: created.id, schema: 'photos/Album', key: { hash: 'vacation' } },
]);
```

On the owner socket, schema list and schema get on a selected database use
`/api/databases/<selector>/...`. On an app socket, `listSchemas()`, `getSchema()`,
and `resolveSchema()` route through `POST /v1/x/databases` (`action: 'schemas'`)
and work under schema read grants without the `databases` extension.

## Set up sharing with People

Sharing setup is done with People's own client, `@lastdb/people-client`.
`peopleClient` ships with the People app at
[EdgeVector/people `client/`](https://github.com/EdgeVector/people/tree/main/client)
and calls the installed `people` command. This package is the data client.
Point both at the same LastDB home. The People client returns the stable
database ID.

Every database is read with `read` and written with `write`, with `database`
set to its ID. The node does what the grants of the database let its key do.
A key that may write directly gets `{ status: 'applied', written, revisions }`: the record is on
disk. A key that may only propose gets `{ status: 'pending', mutation_id,
submission_sequence }`: the node signed a proposal of the one mutation and
wrote no record, and the database changes only when a node that may decide the
proposal publishes it. A key that may do neither is refused with `AppApiError`
403 `permission_denied`.

Before the node signs a proposal it runs the record rule of the database on it,
from its own store. A change that would not be accepted is refused at once and
never sent: the `AppApiError` code is `not_record_creator` (403: a `submit`
member's change to a record another node created) or `expected_state_mismatch`
(409: the record is not in the state the mutation expects; read it again). A
proposal carries one mutation and no file.

Pass `idempotencyKey` (a lowercase UUID) to name the proposal; a retry with the
same key and body finds the proposal already signed. `getWriteStatus(mutationId)`
on a client selected to that database reports `pending`, `published`,
`not_accepted`, or `unknown`. A write the node applied itself does not wait and
is `unknown` there.

```ts
import { randomUUID } from 'node:crypto';

const idempotencyKey = randomUUID();
const answer = await recipient.write([{
  database: albumDatabaseId,
  schema: 'social/Comment',
  op: 'create',
  key: { hash: 'photo-7', range: idempotencyKey },
  record: { social_comment_text: 'Great photo', created_at: new Date().toISOString() },
}], { idempotencyKey });
if (answer.status === 'pending') {
  const { status } = await recipient.select(albumDatabaseId).getWriteStatus(answer.mutation_id);
  console.log(`The write waits: ${status}`);
}
```

## Owner and convenience operations

- `version()`, `requireApiVersion(required)` — `GET /api/version` (served on `owner.sock`
  and bound per-app capability sockets `/tmp/lastdb-app-<uuid>/<N>`, though not shared `apps.sock`).
- `autoIdentity()` — `GET /api/system/auto-identity` (owner socket).
- `listSchemas()`, `getSchema(schemaName)`, `resolveSchema(descriptor)` —
  schema catalog (`GET /api/schemas` / `GET /api/schema/<name>` on the owner socket;
  `POST /v1/x/databases` `action: 'schemas'` on the app socket, where schema read
  grants suffice without the `databases` extension).
- `listDatabases()`, `createDatabase(req, options?)` (optional `{ idempotencyKey }`),
  `select(id)` — named databases (`GET /api/databases` / `POST /api/databases` on the owner
  socket; `POST /v1/x/databases` `action: 'list'` / `'create'` on an app socket granted the
  `databases` extension).
- `getWriteStatus(mutationId)` — what became of a write that answered `pending`.
  Calls `POST /v1/x/databases` (`action: 'write_status'`), so it works on both the
  owner socket and an app socket granted the `databases` extension.

## App API

An app started by the LastDB launcher runs on the app socket. The launcher sets
`LASTDB_SOCKET_PATH` to that socket and `LASTDB_APP` to the app id. On an app
socket (`apps.sock` or a bound capability socket), `read`, `write`, `appBind`,
`changes`, `databases`, and `mailbox` (along with the convenience wrappers
`listSchemas()`, `getSchema()`, `resolveSchema()`, `listDatabases()`,
`createDatabase()`, and `getWriteStatus()`) send `LASTDB_APP` (or the client's
`appId` when `LASTDB_APP` is unset) as `X-LastDB-App` unless `withAppId(appId)`
overrides it, `connect({ appId, socketPath })` / `ownerClient({ appId, socketPath })`
targets an explicit bound capability socket (`lastdb-app-*` or `lastdb-launched-*`)
with a different `appId`, or `defaultHeaders` provides an explicit `X-LastDB-App`
header. On the owner socket (`owner.sock`), `X-LastDB-App` is omitted unless
`withAppId(appId)`, `LASTDB_APP`, or `defaultHeaders['X-LastDB-App']` is explicitly
set, keeping owner calls unattributed for cross-namespace `declare_schema`. Shared
`apps.sock` serves only `/v1/*` calls; bound per-app capability sockets
(`/tmp/lastdb-app-<uuid>/<N>`) also answer `GET /api/version`.

Pass `database` on a read, a mutation, or `changes` to name a database. These
methods do not copy the database chosen by `select`. An omitted `database`
addresses the default database.

- `read(reads)` posts `{ reads }` to `POST /v1/read` and returns one result per
  read, in order. A result is `{ records, next_cursor }`, `{ keys, next_cursor }`
  when the read sets `keys_only: true`, or `{ error: { code, message, index?, reason? } }`.
  A per-item error is returned. It is not thrown. Each read names `schema` and
  exactly one of `key` or `range`, and may set `via`, `limit`, `cursor`,
  `file: true`, and `keys_only: true`. A read with `keys_only: true` and
  neither `key` nor `range` lists the primary keys of the schema; follow
  `next_cursor` for the next page. `range` is one of seven forms: three text
  forms for the primary key (`{ hash }`, `{ hash, prefix }`, `{ hash, start, end }`,
  with `{ hash }` also serving alternate-key fields) plus four typed-value forms
  for a marked alternate-key or sorted field (`{}` for sorted, `{ hash?, prefix }`,
  `{ hash?, start, end? }`, and `{ hash?, end }` with `OrderValue[]` bounds). On
  the owner socket, `file: true` with `file_dir` set to an existing directory asks
  the node to name the file. `file_dir` is refused on the app socket. Inline file
  bytes (`inline_file`) are returned inline with each record on non-`keys_only` reads.
- `write(mutations, options?)` posts `{ mutations }` to `POST /v1/write` and returns
  `{ status: 'applied', written, revisions }` after the write is on disk, or the
  `pending` answer where this node's key may only propose. `create` carries
  `record` and optional `file` / `inline_file`, and no `revision`. `replace`
  adds `revision`. `delete` carries `revision` and no `record`, `file`, or `inline_file`.
  `file` and `inline_file` are `{ path, name?, media_type? }`, a path on disk. On `replace`,
  JSON `null` clears the record's file or inline file. Omitting it keeps it. Every
  mutation in one list names the same database.
- `appBind({ app, database?, launcher_dir? })` posts to `POST /v1/x/app_bind` and returns
  `{ socket, data_dir }` for a registered target app. Requires the `app_bind` extension
  on an app socket. Connect to `socket` in-process via
  `await connect({ appId: app, socketPath: socket })` (or `client.withAppId(app)`).
- `changes({ after?, limit?, schemas?, database?, refresh? })` posts that object to
  `POST /v1/x/changes` and returns `{ id, head, through, gap, changes }`.
  Omit `after` and the read starts at 0. Set `refresh: true` to record
  foreground demand for a background relay refresh. The reply still uses the
  local feed immediately; later polls may reflect new data. Omit it for a
  passive read.
- `databases(body, options?)` posts one action to `POST /v1/x/databases`
  (`options` is a timeout in milliseconds or `{ timeoutMs?, idempotencyKey? }`).
  The reply type follows `body.action`. The body is the owner route's JSON.
  On an app socket, `action: 'schemas'` is permitted under the app's schema read
  grants without the `databases` extension and restricts returned `schemas` and
  `newer_identity_algo_*` aggregates to read-granted schemas; every other action
  requires the `databases` extension.
- `mailbox(request)` posts one action (`identity`, `sign`, `verify`, `seal`, `open`,
  `register_voucher`, `upload`, or `fetch`) to `POST /v1/x/mailbox` and returns
  `{ ok: true, ... }`. Requires the `mailbox` extension on an app socket; binary
  `statement`, `plaintext`, and `object` fields use canonical standard-padded base64.

Version 0.29.1 types the optional explicit environment for voucher registration;
paid operations require it to match the saved connected account when provided.
Version 0.29.0 follows node API 55 (`MIN_SUPPORTED_API_VERSION` 52): adds the permission-gated
`mailbox()` API, durable grant retry keys, and exact-entry grant publication status.
It keeps the same supported node floor; apps check the advertised `mailbox` extension
before using mailbox operations.
Version 0.28.0 follows node API 55 (`MIN_SUPPORTED_API_VERSION` 52): adds `refresh` on
`changes()` / `Changes::refresh`, updates `DatabasesListItem` (`id`, `name`, `publisher`,
`state`, grant-backed `role`), accepts additive error codes/reasons forward-compatibly, and
stops sending `X-LastDB-App` implicitly on owner-socket (`owner.sock`) calls.
Version 0.27.0 replaced `'enrolling'` with `'upgrading'` in `BUSY_CODES` for 503
prepare-stop upgrade holds, removed the stale `DatabasesSpec` type, and exported
`AllSchemas`, `ListingSchemaSide`, `ManifestSchemaSide`, `OrderValue`,
`RangeSorted`, `RangeFieldPrefix`, `RangeFieldFrom`, and `RangeFieldUntil`.
Version 0.26.0 follows node API 52. The TypeScript SDK is unchanged. The Rust client crate gains
`Client::list_schemas()` and `list_schemas_in(database)`, the twin of `listSchemas()`: they use the `schemas`
action of `POST /v1/x/databases` on the app socket, so an app does not call `GET /api/schemas` or look for
the owner socket.
Version 0.25.0 followed node API 52 and added the code `schema_absent` (`SCHEMA_ABSENT_CODE`, `isSchemaAbsent()`) and
`BUSY_CODES` with `isBusy()`. The Rust client crate gains `retry_busy`, `read_many`, `write_many`, `node_status` and `node_ops`.
Version 0.24.0 followed node API 52: the `sharingMode` member of `CreateDatabaseRequest` and of `ListedDatabase`, the `spec` member of `ListedDatabase` and the type `DatabaseSpec` are removed.
Version 0.23.0 followed node API 52: `bindDatabaseSpec()` is removed (a node keeps no sharing spec), and
`databaseId` on a create no longer needs `sharingMode`.
Version 0.22.0 followed node API 51: `write()` takes no `alternates`; the types `Alternates` and
`AlternateValue` are removed. Mark a field as an alternate key in the schema instead.
Version 0.21.0 followed node API 50: `submitProposal()`, `changeRecord()` and
`getShareSubmissionStatus()` are removed (`write()` and `getWriteStatus()` do
their work on every database), and a database row has `may`, `role` and
`default` and no `kind`, `access` or `selfAccess`. Version 0.19.0 added `databases()` and takes the app API types from `contracts/snapshots/lastdb-app-api.openapi.json`.
Regenerate them with `python3 scripts/lints/app_api_types.py --write`.
CI runs the same script with `--check` and fails when the committed file differs.
`src/interface.ts` lists each app API call and the function that makes it; `scripts/lints/sdk_interface.py` fails in CI when a call of that file has no function, or a function names a call the node no longer serves.
Use the schema names: `ReadItem`, `WriteItem`, `AppBindExtensionRequest`,
`AppBindExtensionReply`, `ChangesRequest`, `ChangesReply`, `ChangeEntry`,
`ReadResult`, `WriteResult`, `Record`, `FileInfo`, `FileLink`, `InlineFileInfo`,
`Range`, `ErrorEnvelope`, `WriteCreate`, `WriteReplace`, `WriteDelete`,
`DatabasesRequest`, `DatabasesReplyFor`, `MailboxHeader`, `MailboxRequest`,
and `MailboxReply`.
`AppApiError` is the class for a refused reply.

A read list holds at most 64 items. A write list holds at most 1024 mutations.
A read page defaults to 100 and is capped at 1000. A changes page defaults to
500 and is capped at 500. The node keeps the newest 250000 change entries. The
app socket accepts a body of at most 8388608 bytes. A manifest access list holds
at most 256 names. The exported constants are `APP_API_READS_PER_REQUEST`,
`APP_API_MUTATIONS_PER_REQUEST`, `APP_API_READ_PAGE_DEFAULT`,
`APP_API_READ_PAGE_CAP`, `APP_API_CHANGES_PAGE_DEFAULT`,
`APP_API_CHANGES_PAGE_CAP`, `APP_API_CHANGES_KEPT`,
`APP_API_MANIFEST_ACCESS_ENTRIES`, `APP_API_MAX_BODY_BYTES`,
`APP_API_ERROR_CODES`, and `APP_API_ERROR_REASONS`.

A non-200 reply throws `AppApiError` with `status`, `code`, and `message`
from `{ "error": { "code", "message" } }`, plus `retryAfter` (in seconds) when
the node sends a `Retry-After` header. A refusal that names one mutation
also sets `index`. A write whose condition failed also sets `reason`:
`exists`, `absent`, or `revision`.

A read through an alternate key that the node is still filling waits up to
10 seconds and is then refused with the code `key_filling` (`KEY_FILLING_CODE`).
`isKeyFilling(failure)` is true for that refusal, whether it is a thrown
`AppApiError` or one failed item of a `read()` list (`{ error: { code } }`).
Read again; do not match the message text.

A request that names a schema this node does not hold (the app's schema is not installed or
not loaded here) is refused with HTTP 404 and the code `schema_absent`
(`SCHEMA_ABSENT_CODE`). `isSchemaAbsent(failure)` takes the same shapes as `isKeyFilling`.
Install or declare the schema; a retry does not help.

The node refuses with `busy`, `upgrading`, `birth_pending`, or `first_snapshot_pending`
(`BUSY_CODES`; HTTP 503) before it changes anything when it is loaded or not ready.
`isBusy(failure)` is true for those codes. A
`grant`, `remove_member`, or `publication_status` call before the first snapshot is published is
`first_snapshot_pending` with `Retry-After`; send the same call again after the wait. The same
call can succeed a little later; wait for `AppApiError.retryAfter` when it is sent. Never send a write
again after a timeout (the outcome is unknown) or a `conflict`. A `create`, `replace` or `delete` carries
a condition, so a write sent again after a busy refusal cannot apply twice.

This SDK has the predicates and the codes. The Rust crate `lastdb_app_client` also has
convenience helpers (`retry_busy`, `read_many`, `write_many`, `node_status`, `node_ops`); this SDK has no
retry or splitting helper, and its client takes `timeoutMs`.

```ts
const [page] = await db.read([
  { schema: 'notes/Note', key: { hash: 'n1', range: null } },
]);
if (page !== undefined && 'records' in page) {
  const current = page.records[0];
  if (current !== undefined) {
    const saved = await db.write([
      {
        schema: 'notes/Note',
        op: 'replace',
        key: current.key,
        revision: current.revision,
        record: { ...current.record, title: 'updated' },
      },
    ]);
    if (saved.status === 'applied') {
      console.log(saved.written, saved.revisions);
    }
  }
}
const feed = await db.changes({ after: 1200, schemas: ['notes/Note'] });
console.log(feed.head, feed.gap, feed.changes);
```

## Typed errors

- `NodeTooOldError` — `GET /api/version` reported a lower `api_version` than
  required.
- `CasConflictError` — `409 {error: "cas_conflict"}` with `.schema`, `.key`,
  `.expected`, `.actual`, and `.body`.
- `RequestRejectedError` — `400` / `404` / non-CAS `409` / `413` request or
  target rejection with `.kind`, `.status`, and `.body`.
- `PermissionDeniedError` — `403` posture or namespace denial with `.category`.
- `AuthenticationRequiredError` — `401` credential failure.
- `AppApiError` — non-200 reply from `read`, `write`, `appBind`, `changes`, `databases`, or `mailbox`, with
  `.status`, `.code`, `.message`, and optional `.retryAfter`. A refusal that names one mutation also
  sets `.index`. A failed write condition also sets `.reason` (`exists`,
  `absent`, or `revision`). A per-item read error is a result, not this class.
- `TransportError` / `UnexpectedResponseError` — socket or timeout failure, or
  an HTTP status this client does not model.

## Development

```bash
npm ci
npm run typecheck
npm run lint
npm run build
```
