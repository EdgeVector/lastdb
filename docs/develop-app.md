# Build and publish a LastDB app

LastDB includes `lastdb dev`. It starts isolated nodes, installs the app's
manifest, and launches the app with the same identity and access it gets from
the App Registry. The SDK is the library the app uses to read and write data
over that connection.

This guide targets App API 6. Use the guide, starter and SDK pins for the
release you installed. Check the exact revision when evaluating a pre-release
node. Earlier development builds can report the same API number and use a
different manifest. Local development works before the registry accepts a new
manifest version. Check registry support before planning a release.

## Create an app and write a record

Install a [LastDB release](../README.md#install-on-an-apple-silicon-mac)
(or [build it on Linux](install-linux.md)) with
`lastdb dev init` or `lastdb app new`,
Python 3, and [Bun](https://bun.sh/) 1.2 or newer. Use Bun to resolve the SDK
and commit the resulting `bun.lock` with the app.

Both starters run the same local commands and require a frozen lock in CI.
`lastdb app new` creates a source check. `lastdb dev init` also includes
the shared LastDB development and release gates and a publish workflow.
Review the publish workflow before configuring `LASTDB_PUBLISH_KEY` since
a successful push to main can publish a release.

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

The starter is not a Git repository. Before `lastdb app publish`, including
`--dry-run`, run `git init`, commit the files, and add an HTTPS GitHub origin
that ends in `.git` (`git remote add origin
https://github.com/<owner>/<repo>.git`; the repository can be private). SSH
origins are refused. See [Publish a release](#publish-a-release).

A record's key is the address you send with each write (`key.hash`, and
`key.range` if the schema has one). It is separate from the record body: LastDB
does not compare the key with any field. If you also store the key in a field,
keeping the two equal is your app's job. LastDB builds alternate keys from
fields you mark `alternate_key`, in the same transaction, so a write never
sends them.

The app ID and permissions come from `lastdb-app.json`.
`lastdb dev exec --as-app` supplies `LASTDB_APP`, `LASTDB_SOCKET_PATH` and
`LASTDB_APP_DATA`. The starter connects with the supplied app ID and socket.
Run the app on each LastDB release you intend to support. The round trip
exercises the actual app API and the manifest's grants on that build.

### Add a title field

In `lastdb-app.json`, add a `note_title` entry to the `Note` schema's `fields`
map, next to `note_id` and `note_text`, with a type and a description.

```json
"note_title": {"type": "string", "description": "Title of the note."}
```

In `app.ts`, replace the `db.write` call with a write that includes `note_id`,
`note_text`, and `note_title`.

```ts
const title = 'My first note';
const write = await db.write({
  mutations: [{ schema, op: 'create', key, record: { note_id: id, note_text: text, note_title: title } }],
});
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

Run `lastdb dev check --json` to run the manifest's real `prepare`,
`post_install`, and `probe` steps on a temporary local node. It checks the app
grant and the launcher paths and reports the failing stage as JSON. The
disposable node is removed afterward.

For optional schema advice, run `lastdb app review lastdb-app.json`.

### Add the SDK to an existing app

The [starter baseline](../contracts/sdk-baseline.json) names the recommended
pin for new apps. It can lag the newest package. The pins below speak App
API 6 and Owner API 2. Keep an older compatible pin until you need a fix or
feature and can check that release against the builds your app supports.

If you are moving from 7.9.0 to 7.10.0, read the [SDK upgrade notes](sdk-changes.md).
They show how to edit a note without losing fields a newer app added, and
which record numbers can now cause a read or write to fail.

Keep the dependency pin and lockfile in the app checkout. SDKs have independent
semantic versions. Build Rust's non-exhaustive types with `new`. Read the
error code before inspecting optional detail. A refusal with `needs_upgrade`
means the database needs a newer LastDB before the app can write again.

**TypeScript** uses the published npm package.

```sh
bun add --exact @lastdb/app-sdk@7.9.0
```

**Rust** uses this entry under `[dependencies]` in `Cargo.toml`.

```toml
lastdb_app_client = "=7.9.0"
```

Commit `Cargo.lock` for a Rust app. The client re-exports the wire types.
If you also depend on `lastdb_api` directly, pin the exact version required by
your client and update both in one pull request.

**Python** ships the generated module with the app. Commit
`lastdb-python-sdk.json` with the canonical `source`
(`https://github.com/EdgeVector/lastdb.git`), full 40-character commit
`revision`, `generator` (`scripts/ci/python_sdk_gen.py`), app-relative
`output`, `app_api_version` and `minimum_python` (`3.9`). Verify the source
and commit before running the generator. With a clean checkout at that
revision in `$LASTDB_SOURCE`, generate the module once from the app root.
Run the second command alone in CI so a local edit or stale module fails.

```sh
python3 "$LASTDB_SOURCE/scripts/ci/python_sdk_gen.py" --write --output src/lastdb_app_python.py
python3 "$LASTDB_SOURCE/scripts/ci/python_sdk_gen.py" --check --output src/lastdb_app_python.py
```

Keep the pin and module in one commit. See [Python apps](app-api.md#python-apps)
for the client calls. For an app-provided helper, declare its owning app in
`lastdb-app.json` and load it from that installed release. Keep SDK and
transport source out of the app except for the reproducible Python output.

Run `lastdb dev check` from the app
checkout to validate `lastdb-app.json`, prepare dependencies, and run the
manifest probe against an isolated node before publishing. See the
[TypeScript SDK](../lastdb_app_sdk/README.md) and
[Rust client](../lastdb_app_client/src/lib.rs). Neither defines a wire type:
every request, reply and error is a type of the `lastdb_api` contract crate
(the Rust client re-exports it). Both speak the [same app API](app-api.md).
The manifest declares `"app_api_version": 6`; a node registers no app that
declares another version. To exercise sharing, see
the [multi-node Org recipe](../lastdb_app_sdk/README.md#run-a-local-org).

Generated references, built from source, are on the docs site: the
[HTTP app API reference](https://lastdb.com/docs/api) (every endpoint, request
and reply shape, error, and the auth header) and the
[TypeScript SDK reference](https://lastdb.com/docs/sdk) (every exported
function, class, and type).

### Example apps

The [`examples/`](../examples/README.md) folder has two complete apps beyond the
starter. [Notes with files](../examples/notes-with-files/README.md) attaches a
file to a record and uses a HashRange key, an alternate key, and batch reads
and writes. [Shared list](../examples/shared-list/README.md) puts one list in a
database shared by an owner, a writer and a reader. CI runs both with
`lastdb dev up`, `lastdb dev install`, `lastdb dev check` and a publish dry run.

### Install a local checkout before publishing

To exercise the full managed installer pipeline (staging, `prepare`, schema
placement, sandboxed `probe`, command links, and `trust: "local-checkout"`
receipt) on a dev or local node before pushing a release:

```sh
lastdb dev exec owner -- lastdb app install --from-checkout . --accept-install
```

## Publish agent skills with your app

The TypeScript starter includes `skills/notes-usage/SKILL.md`. Edit it when
you change the starter's commands or workflow.

Declare each skill in `lastdb-app.json`. Use the [Agent Skills
format](https://agentskills.io/specification) for the referenced file, with
`name` matching the manifest key and the same short description in both places.

```json
{
  "skills": {
    "notes-usage": {
      "path": "skills/notes-usage/SKILL.md",
      "description": "Create a note and verify its readback in the LastDB starter app."
    }
  }
}
```

Commit the files with the app. The signed source archive carries the manifest,
instructions, and any supporting files. `lastdb app publish --dry-run --json`
shows the validated skill metadata with the archive details. The `skills` field
is optional for existing apps.

```sh
lastdb app skills catalog notes-demo --channel next --json
lastdb app skills list --json
lastdb app skills list notes-demo --json
lastdb app skills show notes-demo notes-usage
```

`catalog` inspects the listed release before installation. `list` without an
app ID discovers skill names and descriptions from all active installed apps.
App-specific `list` and `show` read the exact installed release. Use
`show --json` for the Markdown and, when available, the installed skill
directory. Sandbox-restricted first-party apps can read a projection of the
publisher's declared skills. The projection includes Markdown and metadata.
App commands still run with the app's granted access and the agent's usual
tool permissions.

On the main local LastDB home, setup and app installs or upgrades register
three built-in skills in the personal skill directories for Codex and Claude
Code. `lastdb-apps` discovers workflow skills from the current app releases.
`lastdb-data` covers selecting databases and reading records by key.
`lastdb-dev` covers isolated development and release preflight.

Setup and app installs fill missing files. After a successful manual or
automatic LastDB upgrade, the new CLI refreshes each unmodified built-in
under `~/.agents/skills` and `~/.claude/skills` independently. It recognizes
older bundled copies by their exact content. New copies carry the build and
a checksum in a Markdown comment. The updater leaves local edits in place
and skips files it cannot recognize. To resume updates, move your
edited `SKILL.md` aside and run `lastdb setup` to install the bundled copy.
The updater leaves symlinks and app-provided workflows alone.

## Publish a release

1. Commit the manifest, code, executable launcher and lockfile. Push the
   commit to a GitHub repository with an HTTPS `origin` URL ending in
   `.git`. Set the manifest's `version`, declare `dependencies` as a JSON object
   (`{}` when there are none), and review `audience` and `access`. (The repository
   can be public or private. Publishing uploads a signed source archive of the
   listed commit to the registry, and `install` fetches that archive, so
   installs never need access to the GitHub repository.) The listing names the exact source commit.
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

   To save the unsigned declaration, replace `--dry-run` with
   `--prepare ../declaration.json`. Choose a new file outside the checkout.
   With `--json`, the command also prints the declaration to standard output.

   Use `--check` to check signing
   and publication prerequisites without submitting a release.

   ```sh
   lastdb app publish --manifest lastdb-app.json --channel next --check --json
   ```

   Read the failed and skipped stages. A saved Cloud session alone leaves
   live publishing eligibility and name availability to the publish request.

3. Publish from a running LastDB home connected to your paid LastDB Cloud account.
   Publishing to the registry is the one step that needs an account; local
   `lastdb dev` work and `--dry-run` need none. Connect the home once
   (`lastdb cloud connect --env prod`), then start the subscription
   (`lastdb cloud payment checkout`). Without them, publish stops with
   `connect the LastDB home to LastDB Cloud, pass --api-key, or set LASTDB_CLOUD_API_KEY`
   or `active paid cloud subscription required`. The node signs
   the listing, and LastDB Cloud supplies a short-lived publishing credential—external
   developers need no AWS or S3 credentials.

   Every published release requires a signed source tarball (`<= 5 MiB` gzipped).
   `lastdb app publish` runs `git archive --format=tar.gz <HEAD>` automatically,
   computes `tarball_sha256` and `size`, signs
   `{kind: "lastdb:app-tarball:v1", app_id, sha, tarball_sha256, size}` with your
   publisher or delegated CI Ed25519 key, and uploads the archive via
   `POST /v5/apps/{app_id}/tarballs` (where the Registry validates archive
   safety and stores it in S3) before submitting the listing to `POST /v5/apps/{app_id}/releases`.
   The first publish of an `app_id` claims it for your LastDB Cloud account and
   pins your root `publisher_key`; every `(app_id, app_version)` pair is
   unconditionally immutable once published.

   ```sh
   lastdb app publish --manifest lastdb-app.json --env prod --channel next
   ```

   To publish from CI without a running `lastdbd` or personal node credentials,
   create an optional delegated CI publish key once on your connected node
   (`lastdb app publish-key create --app notes-demo`), store the returned
   `lastdb_pub_v1_...` token as `LASTDB_PUBLISH_KEY` in CI, and run
   `lastdb app publish --manifest lastdb-app.json --channel next`. Revoke and
   rotate with `lastdb app publish-key revoke <prefix>` without changing the
   app's pinned root publisher key.

   If publish fails, see [Troubleshooting](troubleshooting.md#publishing-an-app).

4. Install from `next` in a fresh dev session. Inspect the plan, then consent.
   The registry installer downloads and verifies the signed S3 source tarball
   directly instead of running `git clone` (so private `"audience": "private"`
   apps install without GitHub credentials), installs from the lockfile, places
   the manifest's schemas, runs the probe, and registers the app's access.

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
   `--accept-install` approves the install plan. `--accept-publisher <key>` is a
   different consent. It applies only when an app that is already installed
   gets a release signed by a different publisher key than the one it was
   installed from, and no signed key rotation links the two. `install` and
   `upgrade` then stop with `publisher key of '<app>' changed`. Pass the new key
   for that one app only after you confirm the change with its publisher. A
   first install never asks for it. See
   [Troubleshooting](troubleshooting.md#what---accept-publisher-means).
   Verify the installed revision matches `git rev-parse HEAD`. Publishers can
   also call the shared
   [app-publish](https://github.com/EdgeVector/.github/blob/main/.github/workflows/app-publish.yml)
   reusable workflow (and the
   [app-lastdb-gates](https://github.com/EdgeVector/.github/blob/main/.github/workflows/app-lastdb-gates.yml)
   development/release gates). Promotion qualifies against Homebrew stable and
   waits neutrally when stable’s app API is behind the manifest’s
   `app_api_version`.
5. Publish that same commit to `stable` when the registry install passes.

   ```sh
   lastdb app publish --manifest lastdb-app.json --env prod --channel stable
   ```

### External developer checklist

- **Clean Git checkout & manifest:** commit `lastdb-app.json` with canonical
  JSON-object `dependencies` (`{}` when none), `access`, `install` steps, and an
  HTTPS GitHub `origin` URL ending in `.git`.
- **Paid LastDB Cloud subscription:** connect a home with `lastdb cloud connect`
  and activate billing with `lastdb cloud payment checkout`. External
  developers never need AWS or S3 credentials.
- **First-publish claim & version immutability:** the first publication of an
  `app_id` claims it and pins your root `publisher_key`; every published
  `(app_id, app_version)` pair is unconditionally immutable.
- **Automatic signed S3 tarball:** `lastdb app publish` creates
  `git archive --format=tar.gz <HEAD>` (`<= 5 MiB`), signs
  `{kind: "lastdb:app-tarball:v1", app_id, sha, tarball_sha256, size}`, and
  uploads it via `POST /v5/apps/{app_id}/tarballs` before listing on
  `POST /v5/apps/{app_id}/releases`; `lastdb app install` and `lastdb app upgrade` fetch and
  verify this S3 archive directly instead of `git clone`.
- **Optional daemon-free CI publishing:** run
  `lastdb app publish-key create --app <app_id>` once on your connected node and
  store the resulting `lastdb_pub_v1_...` token in CI as `LASTDB_PUBLISH_KEY`.

### Key rotation, withdrawal, and revocation

- **Rotate a root publisher key (`lastdb app rotate-key`):** run
  `lastdb app rotate-key <app> --new-key <pubkey>` from the current owner home
  before publishing with the new key. The signed continuity link travels in the
  v2 catalogue so existing installations verify an unrevoked chain and upgrade
  unattended without `--accept-publisher`.
- **Withdraw a release (`lastdb app withdraw`):** run
   `lastdb app withdraw <app> --env prod --channel <channel> --api-version <app-api-version> [--version <ver>]`
  to yank one version (or every eligible version when `--version` is omitted)
  from new selections while leaving already-installed copies and data intact.
- **Revoke a compromised release or key (`lastdb app revoke`):** run
  `lastdb app revoke <app> [--channel <channel>] (--version <ver> | --sha <sha> | --delegate-key <pubkey> | --publisher-key <pubkey>) [--reason <text>]`
  to publish a signed revocation statement; `--delegate-key` and `--publisher-key`
  omit `--channel` by default so the revocation fans out across both `next` and
  `stable` and enforces/retracts app-wide across all channels (`--version` and
  `--sha` default to `next` when `--channel` is omitted). Polling or upgrading
  nodes roll back to an unrevoked retained version or deactivate the app until a
  clean release is installed.

`lastdb dev up --env dev` provisions fresh accounts for testing relay behavior
against LastDB Cloud DEV. Public publisher credentials and registry channels are
managed by `lastdb app publish`. See [the publish reference](../README.md#publish-an-app)
for DEV publication and private listings.

## Rehearse the registry journey with agents

Use the macOS dev-session job in [Log sync proofs](../.github/workflows/log-sync-proofs.yml).
Its registry rehearsal starts fresh `publisher` and `recipient` LastDB Dev
sessions. Give a publisher agent the starter guide and a separate recipient
agent the signed local catalog and the task to create and verify a note.
Ask the recipient to discover the installed workflow with
`lastdb app skills list --json` before reading the selected skill. A reviewer
agent can compare the preview digest, installed commits, consent, and record
readback across the handoff. Run CI builds and product operations on the
hosted Mac.

The rehearsal exercises the real CLI, local publish checks, a signed
archive, a first install with approval, an automatic widened-access upgrade, a failed upgrade, rollback,
and removal with data preserved. It uses disposable signing keys and a
local catalog. The signed listing stands in for the hosted publication
step. The CI summary records the simulated roles and their observed
outcomes. Run separate agent sessions to measure their actual choices.
