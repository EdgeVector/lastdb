# @lastdb/app-sdk

The runtime SDK for LastDB apps. A dependency-free TypeScript client over a
node's Unix socket.

Everything on the wire comes from one contract, `contracts/lastdb_api`, through its two
OpenAPI documents (`contracts/snapshots/lastdb-app-api.openapi.json` and
`contracts/snapshots/lastdb-owner-api.openapi.json`). `src/contract.generated.ts` holds every
request and reply type, the route table `ROUTES` (method, path, request, reply per operation
id), the reply type of each `databases` and `mailbox` action (`ActionReplies`), the versions
and the limits. `src/contract.schemas.generated.ts` holds the schemas as data: the client checks
every request before it is sent and every reply when it arrives, and every object is closed.
Regenerate both with `python3 scripts/lints/app_api_types.py --write`; CI runs `--check`.

There is one protocol version. `LASTDB_API_VERSION` and `LASTDB_APP_API_VERSION` must equal the
node's `api_version` and `app_api_version` exactly; `connect()` checks both and throws
`VersionMismatchError` otherwise. There is no supported range.

## Install

For a new app, start with [Build and publish a LastDB app](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md).
For an existing app, install the exact version from npm and commit the lockfile.

```bash
bun add --exact @lastdb/app-sdk@1.0.0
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

// Uses socketPath when passed, else LASTDB_SOCKET_PATH, else owner.sock inside
// LASTDB_HOME (default ~/.lastdb).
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
import { ownerClient } from '@lastdb/app-sdk';

const db = ownerClient({
  appId: 'my-app',
  socketPath: '/Users/me/.lastdb/owner.sock',
});
await db.checkVersion();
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
  `--env dev --preset org` starts an org of four nodes, each with its own DEV account.
- `lastdb dev down --delete` stops the session and removes its directory: the node homes,
  the relay and the app state, which are all it created. It refuses a directory that is not a
  session directory of this working directory, or one that holds files no session recorded.
  A People checkout passed with `--people-source` is never touched. With no session it
  prints `No session here.` and exits 0, so a cleanup step can always call it.

## Named databases

`listDatabases()` sends the `databases` action `list`: every database of the node, one
`DatabasesListItem` each. A row says what this node's key may do there (`may`), the role the
grants give it (`role`), and whether a call that names no database reaches it (`default`).
`createDatabase({ name, databaseId? })` sends the action `create` and returns the new row.
`databaseId` joins a database that another device of the same owner created; its writes answer
503 `birth_pending` until the birth arrives from the relay. `select(id)` returns a new client
whose schema and database helpers use that database. `read`, `write`, and `changes` do not copy
it: name the database with the `database` field on each item, or omit it for the default database.

```ts
const root = await connect({ appId: 'photos' });
const created = await root.createDatabase({ name: 'photo-drafts' });
const [album] = await root.read([
  { database: created.id, schema: 'photos/Album', key: { hash: 'vacation' } },
]);
```

The schema helpers (`listSchemas()`, `getSchema(name)`, `resolveSchema(descriptor)`) send the
action `schemas` and return `SchemaListRow` values. On an app socket that action works under
schema read grants without the `databases` extension.

## Set up sharing with People

Sharing setup is done with People's own client, `@lastdb/people-client`, which ships with
the People app and calls the installed `people` command. This package is the data client.
Point both at the same LastDB home. The People client returns the database ID.

Every database is read with `read` and written with `write`, with `database` set to its ID. A
key that may write directly gets a `WriteResult` (`status: 'applied'`). A key that may only
propose gets a `WritePending` (`status: 'pending'`, `mutation_id`, `submission_sequence`): the
node signed a proposal of the one mutation and wrote no record. A key that may do neither is
refused with `AppApiError` 403 `permission_denied`. A change the record rule of the database
would not accept is refused at once with `not_record_creator` (403) or
`expected_state_mismatch` (409).

Pass `idempotencyKey` (a lowercase UUID) to name the proposal. `getWriteStatus(mutationId)` on
a client selected to that database returns a `DatabasesStatusReply` whose `status` is
`pending`, `published`, `not_accepted`, or `unknown`.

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

## Client calls

- `read(reads)`, `write(mutations, { idempotencyKey? })`, `changes(request)`,
  `appBind(request)`, `databases(request, { timeoutMs?, idempotencyKey? })` and
  `mailbox(request)`: the app API. `databases` and `mailbox` return the reply type of the
  action they send (`ActionReplies`).
- `listSchemas()`, `getSchema(name)`, `resolveSchema(descriptor)`, `listDatabases()`,
  `createDatabase(input)`, `getWriteStatus(mutationId)`: `databases` actions.
- `version()`, `checkVersion()`, `autoIdentity()`: owner-socket routes (`version` is also
  served on bound capability sockets).
- `call(operationId, request, params)`: any route of `ROUTES`, typed by `RouteTypes`. A route
  under `/api/databases/{database}/` takes `{ database }` as `params`.

An app started by the LastDB launcher runs on the app socket. The launcher sets
`LASTDB_SOCKET_PATH` to that socket and `LASTDB_APP` to the app id. App API calls send
`LASTDB_APP` (or the client's `appId` on an app socket) as `X-LastDB-App`, unless
`withAppId(appId)` overrides it, an explicit bound capability socket was given with another
`appId`, or `defaultHeaders` already carries `X-LastDB-App`. On the owner socket the header is
omitted unless one of those sets it.

A read names `schema` and one of `key` (`KeyInput`, `hash` required), `range`, or neither for a
key list (`keys_only`). A read that matches none of these forms is refused before it is sent.
A result is a records page, a keys page, or an `ErrorEnvelope`: a per-item error is returned,
not thrown. A write item is `WriteCreate`, `WriteReplace` or `WriteDelete`, chosen by `op`.

The limits are exported as `APP_API_READS_PER_REQUEST`, `APP_API_MUTATIONS_PER_REQUEST`,
`APP_API_READ_PAGE_DEFAULT`, `APP_API_READ_PAGE_CAP`, `APP_API_CHANGES_PAGE_DEFAULT`,
`APP_API_CHANGES_PAGE_CAP`, `APP_API_CHANGES_KEPT`, `APP_API_MANIFEST_ACCESS_ENTRIES` and
`APP_API_MAX_BODY_BYTES`. Every value of a closed string enum is exported as
`<Name>Values`, for example `ErrorCodeValues`.

`src/interface.ts` lists each app API call and the function that makes it;
`scripts/lints/sdk_interface.py` fails in CI when a call has no function.

## Errors

- `AppApiError`: the node refused. Every refusal is an `ErrorEnvelope`; the error carries
  `.status`, `.code` (`ErrorCode`), `.message`, and when the node sent them `.index`,
  `.reason` (`exists`, `absent`, `revision`), `.detail` (`ErrorDetail`) and `.retryAfter`.
- `UnexpectedResponseError`: a request or a reply that does not match the contract.
- `VersionMismatchError`: the node speaks another `api_version` or `app_api_version`.
- `TransportError`: no socket, a timeout, or a reply that is not JSON.

`isKeyFilling(failure)` is true for `key_filling` (an alternate key still being filled; read
again). `isSchemaAbsent(failure)` is true for `schema_absent` (install or declare the schema).
`isBusy(failure)` is true for `busy`, `upgrading` and `birth_pending` (`BUSY_CODES`): the same
call can succeed a little later; wait for `retryAfter` when it is sent. Each takes a thrown
`AppApiError` or one failed `read()` item. Never send a write again after a timeout or a
`conflict`.

```ts
const [page] = await db.read([{ schema: 'notes/Note', key: { hash: 'n1' } }]);
if (page !== undefined && 'records' in page) {
  const current = page.records[0];
  if (current !== undefined && current.key.hash !== null) {
    const saved = await db.write([
      {
        schema: 'notes/Note',
        op: 'replace',
        key: { hash: current.key.hash },
        revision: current.revision,
        record: { ...current.record, title: 'updated' },
      },
    ]);
    if (saved.status === 'applied') console.log(saved.written, saved.revisions);
  }
}
```

## Development

```bash
npm ci
npm run typecheck
npm run lint
npm run build
```
