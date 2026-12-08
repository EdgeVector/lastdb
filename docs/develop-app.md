# Build and publish a LastDB app

LastDB includes `lastdb dev`. It starts isolated nodes, installs the app's
manifest, and launches the app with the same identity and access it gets from
the App Registry. The SDK is the library the app uses to read and write data
over that connection.

## Create an app and write a record

Install a [LastDB release](../README.md#install-on-an-apple-silicon-mac) with
`lastdb dev init` (or `lastdb app new`, which creates the same starter),
Python 3, and [Bun](https://bun.sh/) 1.2 or newer. Use Bun to resolve the SDK
and commit the resulting `bun.lock` with the app.

```sh
lastdb dev init notes-demo
cd notes-demo
bun install
lastdb dev up
lastdb dev install owner .
lastdb dev exec --as-app notes-demo owner -- ./bin/notes-demo roundtrip 'Hello LastDB'
```

The app prints `Hello LastDB` after reading back the exact record it created.
The starter leaves the record in the session. `lastdb dev down` stops the
session and keeps its data. Use `lastdb dev up` from the same checkout to
resume it. Local development uses a loopback relay and needs no account.

The app ID and permissions come from `lastdb-app.json`.
`lastdb dev exec --as-app` supplies `LASTDB_APP`, `LASTDB_SOCKET_PATH` and
`LASTDB_APP_DATA`. The starter connects with the supplied app ID and socket.
Run the app on each LastDB release you intend to support. The round trip
exercises the actual app API and the manifest's grants on that build.

### Add a title field

In `lastdb-app.json`, add `note_title` to the `Note` schema's `fields` object
alongside `note_id` and `note_text`.

```json
"note_title": {
  "type": "String",
  "description": "Title of the note."
}
```

In `app.ts`, replace the `db.write` call with a write that includes `note_id`,
`note_text`, and `note_title`.

```ts
const title = 'My first note';
const write = await db.write([
  { schema, op: 'create', key, record: { note_id: id, note_text: text, note_title: title } },
]);
```

Extend the readback check and print the title and text from the returned
record.

```ts
if (note === undefined || note.record.note_text !== text || note.record.note_title !== title) {
  throw new Error('The note read by key differs from the note just written.');
}
console.log(`${note.record.note_title}: ${note.record.note_text}`);
```

Reinstall the manifest in the running dev session and rerun the app.
Adding a field is a compatible schema change. The round trip creates a new
record with both fields and reads it by key.

```sh
lastdb dev install owner .
lastdb dev exec --as-app notes-demo owner -- ./bin/notes-demo roundtrip 'Hello LastDB'
```

The app prints `My first note: Hello LastDB`.

### Check the checkout

Run `lastdb dev check --json` to run the manifest's real prepare and probe on
a temporary local node. It checks the app grant and the launcher paths and
reports the failing stage as JSON. The disposable node is removed afterward.

### Add the SDK to an existing app

Keep the dependency pin and lockfile in the app checkout. These are the
install paths for SDK version 0.29.0.

**TypeScript** uses the published npm package.

```sh
bun add --exact @lastdb/app-sdk@0.29.0
```

**Rust** uses this entry under `[dependencies]` in `Cargo.toml`.

```toml
lastdb_app_client = "=0.29.0"
```

Commit `Cargo.lock` for a Rust app. Run `lastdb dev check` from the app
checkout to validate `lastdb-app.json`, prepare dependencies, and run the
manifest probe against an isolated node before publishing. See the
[TypeScript SDK](../lastdb_app_sdk/README.md) and
[Rust client](../lastdb_app_client/src/lib.rs) for the request and result
types. Both speak the [same app API](app-api.md). To exercise sharing, see
the [multi-node Org recipe](../lastdb_app_sdk/README.md#run-a-local-org).

### Install a local checkout before publishing

To exercise the full managed installer pipeline (staging, `prepare`, schema
placement, sandboxed `probe`, command links, and `trust: "local-checkout"`
receipt) on a dev or local node before pushing a release:

```sh
lastdb dev exec owner -- lastdb app install --from-checkout . --accept-install
```

## Publish a release

1. Commit the manifest, code, executable launcher and lockfile. Push the
   commit to a public GitHub repository with an HTTPS `origin` URL ending in
   `.git`. Set the manifest's version and review its audience, access and
   dependencies. The listing names the exact source commit.
2. Validate the registry submission using the running dev session.

   ```sh
   lastdb dev exec owner -- lastdb app publish --manifest lastdb-app.json \
     --channel next --dry-run --json
   ```

   The JSON contains the unsigned listing and the registry install plan. A
   rejected declaration or plan returns a stage, an error, and a failing exit
   status. Run `lastdb dev check --json` to exercise the plan's commands and
   launcher. The dry run uses local validation and requires no registry
   credential. The registry verifies publisher ownership when you publish.

3. Publish from a running LastDB home connected to your paid LastDB Cloud account.
   The node signs the listing and LastDB Cloud supplies the publisher credential.

   ```sh
   lastdb app publish --manifest lastdb-app.json --env prod --channel next
   ```

   To publish from CI instead of your local node, create an optional delegated
   CI publish key once on your connected node (`lastdb app publish-key create --app notes-demo`),
   store the returned `lastdb_pub_v1_...` token as `LASTDB_PUBLISH_KEY` in CI,
   and run `lastdb app publish --manifest lastdb-app.json --channel next` (no
   running `lastdbd` or personal node credentials required). Revoke and rotate
   with `lastdb app publish-key revoke <prefix>` without changing the app's
   pinned root publisher key.

4. Install from `next` in a fresh dev session. Inspect the plan, then consent.
   The registry installer fetches the source commit, installs from the lockfile,
   places the manifest's schemas, runs the probe and registers the app's access.

   ```sh
   lastdb dev --session registry-proof up
   lastdb dev --session registry-proof exec owner -- lastdb app install notes-demo --env prod --channel next
   lastdb dev --session registry-proof exec owner -- lastdb app install notes-demo --env prod --channel next --accept-install
   lastdb dev --session registry-proof exec owner -- lastdb app status notes-demo --check --json
   lastdb dev --session registry-proof exec owner -- lastdb app run notes-demo notes-demo roundtrip 'From the registry'
   lastdb dev --session registry-proof down
   ```

   The starter's probe checks the launcher and SDK load without writing a
   record. It leaves read/write verification to the explicit `roundtrip` command.
   Verify the installed revision matches `git rev-parse HEAD`. Publishers can
   also use the [app-promote-stable](https://github.com/EdgeVector/.github/tree/main/app-promote-stable)
   GitHub Action to qualify a `next`-listed release against released Homebrew
   stable LastDB and promote it to `stable`.
5. Publish that same commit to `stable` when the registry install passes.

   ```sh
   lastdb app publish --manifest lastdb-app.json --env prod --channel stable
   ```

### Key rotation, withdrawal, and revocation

- **Rotate a root publisher key (`lastdb app rotate-key`):** run
  `lastdb app rotate-key <app> --new-key <pubkey>` from the current owner home
  before publishing with the new key. The signed continuity link travels in the
  v2 catalogue so existing installations verify an unrevoked chain and upgrade
  unattended without `--accept-publisher`.
- **Withdraw a release (`lastdb app withdraw`):** run
  `lastdb app withdraw <app> --env prod --channel <channel> --api-version 1 [--version <ver>]`
  to yank one version (or every eligible version when `--version` is omitted)
  from new selections while leaving already-installed copies and data intact.
- **Revoke a compromised release or key (`lastdb app revoke`):** run
  `lastdb app revoke <app> --channel <channel> (--version <ver> | --sha <sha> | --delegate-key <pubkey> | --publisher-key <pubkey>) [--reason <text>]`
  to publish a signed revocation statement; polling or upgrading nodes roll
  back to an unrevoked retained version or deactivate the app until a clean
  release is installed.

`lastdb dev up --env dev` provisions fresh accounts for testing relay behavior
against LastDB Cloud DEV. Public publisher credentials and registry channels are
managed by `lastdb app publish`. See [the publish reference](../README.md#publish-an-app)
for DEV publication and private listings.
