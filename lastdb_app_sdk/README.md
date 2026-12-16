# @lastdb/app-sdk

Use `connectApp()` for app operations and `connectOwner()` for administrative tools.
The original `connect()` and `LastDbClient` retain access to both method sets.
Both honor the launcher socket. Without an explicit socket, app clients select
the app socket and owner clients select the owner socket. The node enforces
permissions on each socket. Administrative calls first request the owner API
version and require an exact match. Health and version discovery remain available
on a mismatch. App operations do not depend on the owner version.

The runtime SDK for LastDB apps. A dependency-free TypeScript client over a
node's Unix socket.

The whole client is generated from one contract, `contracts/lastdb_api`, through its two
OpenAPI documents (`contracts/snapshots/lastdb-app-api.openapi.json` and
`contracts/snapshots/lastdb-owner-api.openapi.json`). `scripts/ci/ts_sdk_gen.py` writes:

- `src/contract.generated.ts`: every request and reply type, the versions and the limits;
- `src/contract.schemas.generated.ts`: the schemas as data, which the client checks every
  request and reply against. Requests are strict. Replies can carry extra fields.
- `src/client.generated.ts`: `LastDbClient` with one method for each route and one for each
  action of `/app/v6/x/databases` and `/app/v6/x/mailbox`, the headers each route declares, one error
  class for each refusal code, the retry policy, the read and write list limits, and the socket
  rule.

The only hand-written code is `src/transport.ts`, which moves the bytes of one request over the
socket, and `src/index.ts`. The generated files are not committed: `npm run generate` writes
them (it runs `python3 ../scripts/ci/ts_sdk_gen.py --write`, so building needs Python 3 and the
workspace), and `build`, `typecheck`, `lint` and `prepack` run it first. The npm package holds the
compiled `dist/`, so an app that installs it needs neither. The Rust client `lastdb_app_client` is generated from the same documents and has the
same methods.

An app checks one version. `LASTDB_APP_API_VERSION` must equal the node's `app_api_version`
exactly; `checkVersion()` asks `GET /app/v6/version`, checks it and throws `NodeVersionError` otherwise. There is no supported
range. The node's `api_version` identifies its owner API. The SDK has its
own semantic version. SDK 7.9.0 speaks App API 6 and Owner API 2.

## Install

For a new app, start with [Build and publish a LastDB app](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md).
For an existing app, install the exact version from npm and commit the lockfile.

```bash
bun add --exact @lastdb/app-sdk@7.9.0
```

The SDK reports `needs_upgrade` as `NeedsUpgradeError`. Prompt the user to
upgrade LastDB before retrying the write.

See the [SDK release runbook](https://github.com/EdgeVector/lastdb/blob/main/docs/runbooks/app-sdk-release.md)
for how the package is built and released.

## Schema design

Before you wire reads and writes, design the app's schemas with the built-in
advisor:

```sh
lastdb app new my-app
lastdb app review lastdb-app.json --env prod
```

`lastdb app review` fetches and verifies the signed registry rank file (falling
back to offline built-in vocabulary advice if the rank file cannot be reached),
then reviews field names and types against the canonical vocabulary. Publish prints the same advice as
warnings; it never blocks on them.

## Quickstart

```ts
import { connectApp } from '@lastdb/app-sdk';

// Uses socketPath when passed, else LASTDB_SOCKET_PATH, else apps.sock inside
// LASTDB_HOME (default ~/.lastdb). The app id defaults to LASTDB_APP.
const db = connectApp({ appId: 'my-app' });
await db.checkVersion();

await db.write({
  mutations: [
    {
      schema: 'my-app/Concept',
      op: 'create',
      key: { hash: 'c1' },
      record: { id: 'c1', title: 'hello' },
    },
  ],
});

const { results: [page] } = await db.read({
  reads: [{ kind: 'key', schema: 'my-app/Concept', key: { hash: 'c1' } }],
});
if (page !== undefined && 'records' in page) {
  console.log(page.records[0]);
}
```

`connectApp()` throws a `TransportError` when no socket is at the path; `new AppClient(options)`
checks nothing until the first call.

## Run a local org

From your app directory:

```sh
lastdb dev up --preset org
lastdb dev status
lastdb dev exec writer -- npm run dev -- --port 3001
lastdb dev exec reader -- npm run dev -- --port 3002
```

The org uses the preset from your installed People source when available. Otherwise the CLI fetches, with Git once, the People release that the registry lists for this build's app API (`--channel stable` by default; `--channel next` for a release before stable).
For a checkout use `lastdb dev up --preset org --people-source /path/to/people`.
The owner, writer, contributor and reader are real nodes. Each gets a fresh
identity, its own home and app state, and uses the CLI's bundled loopback relay.
Python 3 is required. Once People is available, setup and sync run locally.

Run one app in each terminal. The ordinary `connectApp({appId})` selects that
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

`databasesListAction({ action: 'list' })` returns every database of the node, one
`DatabasesListItem` each. A row says what this node's key may do there (`may`), the role the
grants give it (`role`), and whether a call that names no database reaches it (`default`).
`databasesCreateAction({ action: 'create', name, database? })` creates or joins a database.
`database` (an id) joins a database that another device of the same owner created; its writes answer
503 `creation_pending` until the birth arrives from the relay (the client sends them again). Name
the database with the `database` field of each read, write and action, or omit it for the
default database.

```ts
const root = connectApp({ appId: 'photos' });
const { database } = await root.databasesCreateAction({ action: 'create', name: 'photo-drafts' });
const { results: [album] } = await root.read({
  reads: [{ kind: 'key', database: database.id, schema: 'photos/Album', key: { hash: 'vacation' } }],
});
```

`databasesSchemasAction({ action: 'schemas' })` lists the schemas. On an app socket that action
works under schema read grants without the `databases` extension.

## Set up sharing with People

Sharing setup is done with People's own client, `@lastdb/people-client`, which ships with
the People app and calls the installed `people` command. This package is the data client.
Point both at the same LastDB home. The People client returns the database ID.

Every database is read with `read` and written with `write`, with `database` set to its ID. A
key that may write directly gets a `WriteResult` (`status: 'applied'`). A key that may only
propose gets a `WritePending` (`status: 'pending'`, `mutation_id`, `submission_seq`): the
node signed a proposal of the one mutation and wrote no record. A key that may do neither is
refused with `AppApiError` 403 `permission_denied`. A change the record rule of the database
would not accept is refused at once with `not_record_creator` (403) or
`expected_state_mismatch` (409).

Pass `idempotencyKey` (a lowercase UUID) in the call options to name the proposal.
`databasesWriteStatusAction({ action: 'write_status', database, mutation_id })` returns a
`DatabasesStatusReply` whose `status` is `pending`, `published`, `not_accepted`, or `unknown`.

```ts
import { randomUUID } from 'node:crypto';

const idempotencyKey = randomUUID();
const answer = await recipient.write({
  database: albumDatabaseId,
  mutations: [{
    schema: 'social/Comment',
    op: 'create',
    key: { hash: 'photo-7', range: idempotencyKey },
    record: { social_comment_text: 'Great photo', created_at: new Date().toISOString() },
  }],
}, { idempotencyKey });
if (answer.status === 'pending') {
  const { status } = await recipient.databasesWriteStatusAction({
    action: 'write_status',
    database: albumDatabaseId,
    mutation_id: answer.mutation_id,
  });
  console.log(`The write waits: ${status}`);
}
```

## Client calls

Every method is generated. A method takes the route's path parameters first, then its request
(the contract request type), then `CallOptions` (`idempotencyKey` where the route reads
`Idempotency-Key`, `timeoutMs`, `retry`). An option the route does not read is refused.

- The app API: `read`, `write`, `changes`, `appBind`, `databases` and `mailbox`.
- One method for each action: `databases<Action>Action` (`databasesListAction`,
  `databasesCreateAction`, `databasesGrantAction`, ...) and `mailbox<Action>Action`
  (`mailboxSignAction`, `mailboxSealAction`, ...). Each returns the reply type of its action.
- The owner socket routes, named by their operation id: `version`, `status`, `listSchemas`,
  `getSchema(name)`, `databasesCreate`, ... A schema or store route names a database in its
  request: `listSchemas({ database })`, `appsDeclareSchema({ database, app_id, schema })`. Omit
  `database` for the default database.
- `checkVersion()` and `withAppId(appId)`.

An app started by the LastDB launcher runs on the app socket. The launcher sets
`LASTDB_SOCKET_PATH` to that socket and `LASTDB_APP` to the app id. A route that declares
`X-LastDB-App` sends the client's app id: `options.appId`, else `LASTDB_APP`. `appId: null` or
`''`, and `withAppId(null)` or `withAppId('')`, send none.

A read names `schema` and one of `key` (`KeyInput`, `hash` required), `range`, or neither for a
key list (`keys_only`). A result is a records page, a keys page, or an `ErrorEnvelope`: a
per-item error is returned, not thrown; `apiError(200, result.error)` gives its typed error.
`read` first sends again only the items whose result is a retryable refusal (`key_filling`,
`busy`, ...), in order, with the call's retry policy, and puts each new result in the item's
place; a result that is still a refusal after the last run is returned. A
write item is `WriteCreate`, `WriteReplace` or `WriteDelete`, chosen by `op`.

A read list over `APP_API_READS_PER_REQUEST` is sent as several calls, in order, and the replies
are joined. Such a list is not atomic: when a part fails, the client throws a `SplitCallError`
whose `completed` counts the items answered before that part and whose `cause` is the failure.
A write list over `APP_API_MUTATIONS_PER_REQUEST` is refused with a `ContractMismatchError` before
anything is sent: a write is one atomic request.
The other limits are exported as `APP_API_READ_PAGE_DEFAULT`, `APP_API_READ_PAGE_CAP`,
`APP_API_CHANGES_PAGE_DEFAULT`, `APP_API_CHANGES_PAGE_CAP`, `APP_API_CHANGES_KEPT`,
`APP_API_MANIFEST_ACCESS_ENTRIES` and `APP_API_MAX_BODY_BYTES`. Every value of a closed string
enum is exported as `<Name>Values`, for example `ErrorCodeValues`.

### Edit a record

Pass the complete row from a read, with the same schema and database. For example,

```ts
await client.update({ schema: 'notes/Note', current: row, set: { title: 'Plan' }, remove: ['color'] });
```

The SDK preserves every other field and both attachments. It sends one replacement
using the original key and revision. If the revision has changed locally, the
caller gets a conflict. Each named field is replaced in full. Use `remove` to
drop a field and `set: { color: null }` to store null if the schema permits it.

The client rejects non-finite record numbers and integers outside
−9,007,199,254,740,991 through 9,007,199,254,740,991 on reads and writes,
including nested values. A `ContractMismatchError` names the field. Use strings
for large identifiers from the start. Converting an already rounded number to
a string cannot restore its original digits.

## Errors

- `AppApiError`: the node refused. Each code has its own subclass (`ConflictError`,
  `SchemaAbsentError`, `BusyError`, ...). The error carries `.status`, `.code`, `.error` (the
  contract `Error`: `message`, and when the node sent them `index`, `reason` and `detail`),
  `.retryAfter` and `.retryable`.
- `ContractMismatchError`: a request or a reply that does not match the contract.
- `NodeVersionError`: the node speaks another `api_version` or `app_api_version`.
- `TransportError`: no socket, a timeout, or a broken connection.
- `SplitCallError`: one part of a split list failed.

A retryable refusal (`RETRYABLE_CODES`: `busy`, `upgrading`, `creation_pending`, `key_filling`,
...) is retried up to `RETRY_POLICY.attempts` total attempts. The wait comes from
`retry_after_ms`, then `Retry-After`, then an increasing delay. A batch waits for the
longest delay among failed items. If the wait exceeds `maxWaitMs`, the client returns
the refusal. Pass `retry: NO_RETRY` to send once. A transport failure leaves the
outcome unknown and stops automatic retries.

```ts
import { ConflictError } from '@lastdb/app-sdk';

const { results: [page] } = await db.read({ reads: [{ kind: 'key', schema: 'notes/Note', key: { hash: 'n1' } }] });
const current = page !== undefined && 'records' in page ? page.records[0] : undefined;
if (current !== undefined && current.key.hash !== null) {
  try {
    const saved = await db.write({
      mutations: [{
        schema: 'notes/Note',
        op: 'replace',
        key: { hash: current.key.hash },
        revision: current.revision,
        record: { ...current.record, title: 'updated' },
      }],
    });
    if (saved.status === 'applied') console.log(saved.written, saved.revisions);
  } catch (error) {
    if (!(error instanceof ConflictError)) throw error;
    console.log(`changed meanwhile: ${error.error.reason}`);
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
