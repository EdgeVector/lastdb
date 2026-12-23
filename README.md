# LastDB

**Build collaborative apps. Don't run infrastructure.**

LastDB is a local, multi-user NoSQL database for Mac apps. Each person's data
lives in a database on their own Mac. LastDB Cloud backs it up and relays
changes between devices and people, encrypted before it leaves the device.
Apps declare schemas and read and write records by key through the app API.

[Website](https://lastdb.com/) · [Install](https://lastdb.com/docs/install) ·
[Build an app](https://lastdb.com/developer) · [Apps](https://lastdb.com/apps) ·
[LastDB Cloud](https://lastdb.com/cloud) · [Docs](https://lastdb.com/docs)

- **Install:** [Install on an Apple Silicon Mac](#install-on-an-apple-silicon-mac)
- **Build an app:** [the app developer guide](docs/develop-app.md) takes a new app from `lastdb dev init` to a published release.
- **Codex and MCP** — [Connect to LastDB and use installed apps](docs/mcp.md) with `lastdb mcp`.
- **App API:** [docs/app-api.md](docs/app-api.md), with the OpenAPI contract in `contracts/snapshots/lastdb-app-api.openapi.json`.
- **Contribute:** the [EdgeVector contributing guide](https://github.com/EdgeVector/.github/blob/main/CONTRIBUTING.md) says how to report a problem or ask for a change. [CONTRIBUTING.md](CONTRIBUTING.md) says how to build from source and what CI checks.
- **SDKs:** TypeScript [`@lastdb/app-sdk`](lastdb_app_sdk/README.md) and Rust [`lastdb_app_client`](lastdb_app_client/README.md). See [SDK changes and upgrade notes](docs/sdk-changes.md).

## What you can do with LastDB

1. **Start on your Mac with an app.** Install an app from the
   [LastDB App Registry](https://lastdb.com/apps). It runs locally on your Mac,
   with your data stored in a database you control.
2. **Back up your databases.** LastDB Cloud backs up your data, encrypted
   before it leaves your device. Restore on a new Mac with your recovery phrase.
   ([Backup and recovery](https://lastdb.com/docs/backup-recovery))
3. **Pick up on another Mac.** Use the same database across your Macs. Work
   locally while LastDB Cloud keeps your changes in sync.
4. **Build your own app.** Build on LastDB's local database, with storage,
   encryption, and sync available for your app. Build on existing apps, too: use
   [People](https://lastdb.com/apps/people)'s contacts and invitations, or run
   [Brain](https://lastdb.com/apps/brain) in a team database with
   [Org](https://lastdb.com/apps/org). ([Start building](https://lastdb.com/developer))
5. **Share what you build.** Publish your app to the registry so others can use
   it with their own data. Publishing a new app or an update requires a paid
   LastDB Cloud account; published releases keep working without one.
   ([Publish your app](https://lastdb.com/docs/publishing))
6. **Bring your team together.** Share a database with your organization.
   Choose who can read and who can write, so everyone works with the same data.
   ([Share a database](https://lastdb.com/docs/sharing))
7. **Different roles. Same database.** Create a shared whiteboard, a team
   workspace, or a community feed. Decide who can read, contribute, edit, and
   approve changes.

## How it works

- **Local.** Apps read and write through LastDB on your Mac. Cloud adds backup
  and sharing; local use stays free.
- **Encrypted.** Your Mac encrypts before upload. LastDB Cloud stores and
  delivers the data without reading its contents. It is a central relay, not a
  peer-to-peer network.
- **Permissioned.** Signed grants set each member's role: Read grants permit
  reading, Submit grants permit publisher-reviewed proposals, and Write grants
  permit direct changes. Each device checks signatures and hash links before
  applying shared history.
- **Keyed.** Read records by primary or alternate key, read a range under one
  hash, or list a schema's primary keys one page at a time. There is no filter
  on a field value.
- **Registry.** Apps install and upgrade from the signed
  [LastDB App Registry](https://lastdb.com/apps). It pins each app's publisher,
  resolves the versions of the apps it depends on, and rolls an installed app
  back when a release is revoked. Publishing to it is part of building an app
  ([Publish an app](#publish-an-app)).

Explore each layer in the [interactive system guide](https://lastdb.com/explore/#diagram).

## Alpha notes for developers

- LastDB is in alpha and under heavy development. Keep your own copy of data you cannot lose.
- Apple Silicon Macs only. Intel Macs, Linux and Windows are not supported yet.
- Stay on the **stable** channel, the default for a Homebrew install
  (`lastdb upgrade --status` shows `Channel: stable`). The nightly channel changes every day.
- `lastdb upgrade` never changes a home in place across a home format change.
  It refuses that release and keeps your current build and data.
  What stable promises, and what it does not: [docs/stability.md](docs/stability.md).
- Check [known issues](docs/known-issues.md) and [troubleshooting](docs/troubleshooting.md) when something goes wrong. [lastdb.com/docs/support](https://lastdb.com/docs/support) says what to attach to a bug report. Account, billing, data and privacy questions: support@lastdb.com.
- Ask questions in [GitHub Discussions Q&A](https://github.com/EdgeVector/lastdb/discussions/categories/q-a) (we reply within 2 working days) and share what you build in [Show and tell](https://github.com/EdgeVector/lastdb/discussions/categories/show-and-tell); report bugs and developer friction in [GitHub issues](https://github.com/EdgeVector/lastdb/issues/new/choose).
  Report security problems as [SECURITY.md](SECURITY.md) describes.

## Repository

The LastDB monorepo — one cargo workspace for the platform: `fold_db`
(core library), `lastdb_node` (Mini product: `lastdb` + `lastdbd`),
shared schema types and offline advice vocabulary, shared host/identity
crates, and related tools.

**Product today is LastDB Mini only.** The headless daemon is `lastdbd`
and the CLI is `lastdb`, both built from `lastdb_node`. There is no
desktop UI, Tauri app, or DMG release train in this tree. The pre-Mini
desktop surface lived on branch `archive/desktop-dmg-pre-removal` and
must not be resurrected here.

Compatibility note: several crate names, package names, command shims,
environment variables, hostnames, and on-disk paths still contain
`fold_db`, `folddb`, or `FOLDDB_*`. Those are literal names preserved for
existing installs and scripts; user-facing product copy should say LastDB.

Migrated from four separate repos on **2026-05-13**. Mini-only cutover
deleted the desktop node on **2026-07-12**.

## Install on an Apple Silicon Mac

Install LastDB, write your first record and read it back in under one minute.

> **Alpha platform support:** LastDB alpha is supported on **Apple Silicon macOS (`aarch64-apple-darwin`) only**. Intel Macs, Linux, and Windows are not supported in alpha. Linux developers can [build from source](docs/install-linux.md) and use the app developer tools.

With Homebrew on your PATH, run this as your login user:

```sh
brew install edgevector/lastdb/lastdb && lastdb setup --non-interactive --json
```

A successful result has `ready: true` and the running daemon build in
`database.build`. Use `lastdb app list` to discover compatible apps. To install
one, use its name from the first column. For example:

```sh
lastdb setup --app lastsecrets --non-interactive --json
```

Selecting an app authorizes its signed listing's install steps. Each app declares
its own requirements and checks. The result includes the selected app's exact
revision. On failure the exit status is nonzero and `error.stage` and
`error.detail` explain where setup stopped. Setup installs or upgrades every
transitive dependency the app requires automatically, with no approval step
(pass `--exclude-app <app>` to refuse an app anywhere in the closure; a
conflict fails with an error and changes nothing). A running database can be
reused.

Interactive `lastdb setup` shows your 24-word recovery phrase and asks you to confirm it. The phrase is the only way to restore your LastDB Cloud backup on a new machine. `lastdb identity recovery-phrase` shows it again.

## Data model notes

Use one schema with fields marked as alternate keys when several keys must find the same records.
Keep canonical field definition reuse separate from mutable record values.
Existing homes move by a copy into a fresh home, not by an in-place conversion.

Every record write also appends one entry to a numbered list of changed keys, in the same transaction.
An entry holds a number, the schema, the record key, and a delete flag. It holds no values.
An app reads `POST /app/v6/x/changes` with `after`, `limit`, and `schemas`, keeps the returned `id` and `through`, and reads the records by key.
LastDB keeps the newest 250,000 entries and no state for a reader. When `gap` is true or `id` differs, the app rebuilds from key pages.

The app API is defined in `contracts/lastdb_api` (`contracts/snapshots/lastdb-app-api.openapi.json`).

## Telemetry and crash reporting

LastDB sends **anonymous usage counts** by default and **crash reports only if you opt in**.
[`docs/privacy.md`](docs/privacy.md) lists everything that leaves your machine.

- **Anonymous usage counts (on by default).** Small events such as `setup_done` or `app_install`, with a random install id, the LastDB version and channel, the OS and the CPU architecture. They never hold record data, keys, paths, names, IP addresses or error text. Turn them off with `lastdb telemetry usage off`, `LASTDB_TELEMETRY=off` or `DO_NOT_TRACK=1`. They are off automatically when `CI` is set, and always off in `lastdb dev` throwaway nodes. The first command in a home that sees `CI`, `DO_NOT_TRACK=1` or `LASTDB_TELEMETRY=off` records the off switch in that home, so the daemon stays off too. Events from a home connected to the DEV cloud go to DEV, not production. Check with `lastdb telemetry status`.
- **Crash and error reports to Sentry (opt-in, off by default).** Unless you opt in, `lastdb` and `lastdbd` do not create a Sentry client. Manage it with `lastdb telemetry on|off|status` (a marker file at `${LASTDB_HOME:-$HOME/.lastdb}/telemetry-opt-in`; run `lastdb service restart` afterwards) or set `LASTDB_TELEMETRY=1` or `0` for one command or session. `DO_NOT_TRACK=1` keeps both off.

When crash reports are on, an event holds only the release SHA, `environment=user`, OS name, binary name, a sanitized error code and source location, an HTTP status code if any, and code-only stack frames from LastDB crates. It never holds record data, keys, schema names, file contents or paths, user or host names, credentials or free-form error text. See [`SECURITY.md`](SECURITY.md#telemetry-and-crash-reporting).

## Layout

```
.
├── Cargo.toml                  # workspace root, path deps for everything internal
├── .github/workflows/          # CI gates and GitHub release train (tag push → Homebrew)
├── app_identity_crypto/        # Ed25519 + JCS + signed registry-list helpers
├── contracts/                  # canonical wire & on-disk contracts + OpenAPI/manifest snapshots
│   └── {disk_format,encrypted_mailbox,lastdb_cloud_api,lastdb_api,mutation_log,relay_protocol,snapshots}
├── docs/                       # app API contract, home format, developer guide, and designs
├── examples/                   # schema-advisor example inputs
├── fold_db/                    # core LastDB engine, pure model, and observability
│   └── crates/{core,model,observability}
├── lastdb_app_client/          # blocking Rust app client (Unix-socket app API)
├── lastdb_app_sdk/             # TypeScript app SDK (Unix-socket app API)
├── lastdb_ffi/                 # UniFFI embedded-node bindings for mobile hosts
├── lastdb_node/                # Mini product: lastdb + lastdbd (host, UDS, sync)
├── reference_relay/            # in-repo relay for the CI proofs
├── relay_probe/                # relay checks a real node cannot make (raw signed entries, no model)
├── relay_transfer/             # presigned blob uploads and downloads
├── schema_service/             # shared schema types + offline advice vocabulary
│   └── crates/{schema_types,core}
├── scripts/                    # CI lints, benchmarks, release, and cloud checks
├── shared_record/              # shared record values and keys against the store
└── vendor/laststore/           # disk engine: disk format v2 (`laststore::disk_run`)
```

## What's deployed where

| Component | Where the source lives | Where it deploys |
| --- | --- | --- |
| LastDB Mini (`lastdb` + `lastdbd`) | `lastdb_node` | Homebrew `edgevector/lastdb/lastdb` via [`.github/workflows/stable-release.yml`](.github/workflows/stable-release.yml) → `EdgeVector/homebrew-lastdb` |

Releases: nightly GitHub prereleases from `.github/workflows/nightly-release.yml`. There is no DMG
or desktop-app channel. A nightly is named `<workspace version>-nightly.<date>.g<commit>`, for
example `0.24.0-nightly.<date>.g<commit>`. The workspace version (`[workspace.package]` in
`Cargo.toml`) is the base version of a nightly and the oldest number a stable release of that
source takes; a stable release carries its own number (for example `0.24.1`), shown by
`brew info edgevector/lastdb/lastdb` and `lastdb --version`. Every signed change says which LastDB
wrote it and which LastDB it needs (`contracts/mutation_log/src/versions.rs`), so raise the
workspace version in the change that adds a `needs` line above it.

## Record size limit

A record write (`POST /app/v6/write`) enforces a 64 KiB record cap. An oversized
record returns HTTP 413 with app API error code `too_large`. Store larger
payloads as a record file (or an inline file up to 64 KiB).

## Build

[CONTRIBUTING.md](CONTRIBUTING.md) lists the prerequisites and the checks CI runs.

```bash
cargo build --workspace
cargo clippy --workspace --lib --bins --locked -- -D warnings
cargo fmt --all
```

Default product scope (no `--workspace`) is the Mini-related members in
`default-members` (includes `lastdb_node`, `fold_db`, schema crates, etc.).

### Local `sccache` wrapper

If `~/.cargo/config.toml` enables `rustc-wrapper = "sccache"`, keep the
daemon resident during long workspace builds:

```toml
[env]
SCCACHE_IDLE_TIMEOUT = "0"
```

The default `sccache` idle timeout can let the daemon exit during a build
lull. Under heavy local concurrency, the next rustc invocation can race the
dead or dying daemon and fail with `sccache ... (exit status: 254)` even
though the crate itself is unchanged. `SCCACHE_IDLE_TIMEOUT = "0"` removes
that death-during-lull race; use `RUSTC_WRAPPER= cargo ...` as a per-build
escape hatch if a project needs to bypass the wrapper.

## Local development

### Build a LastDB app

Use [the app developer guide](docs/develop-app.md) to scaffold a TypeScript app,
run it on an isolated node, and publish the same checkout to the App Registry.

### Multi-node development

`lastdb dev up --preset org` starts a local org. Use `lastdb dev exec writer -- <command>`
to run your app on a particular node. The [developer SDK guide](lastdb_app_sdk/README.md#run-a-local-org)
covers the People preset, offline edits, the shared database ID and resuming a session.

### LastDB Mini (`lastdb` / `lastdbd`)

From the workspace root:

```bash
# release-shaped binaries (what Homebrew ships)
cargo build --release -p lastdb_node --bin lastdb --bin lastdbd

# point at a throwaway home instead of your primary ~/.lastdb
export LASTDB_HOME="$(mktemp -d /tmp/lastdb-dev-XXXXXX)"
./target/release/lastdbd
# in another shell:
./target/release/lastdb status
# exit 0 only when the owner socket answers /health; exit 1 prints
# `lastdbd: not reachable — <reason>` on line 1
```

For the released binaries, follow [Install on an Apple Silicon Mac](#install-on-an-apple-silicon-mac).

`lastdb status` prints the daemon, the home and, when a cloud connection is saved, a `Cloud sync:` line.
A `Snapshot:` line (after the `Cloud sync:` line when there is one) says where the newest snapshot of the personal database is: when it
was taken (local time), its files and size, the relay, and how far it covers this device
(`Snapshot: none yet` before the first). If a relay refuses a snapshot file for its size, a
`Snapshot blocked:` line says which file and why. The same facts are in `/api/v2/status` as
`cloud_sync.snapshot`.

Use `lastdb --help` to see the commands in the installed release.

| Command | Use |
|---|---|
| `setup` | Start or reuse your local database and optionally install a signed registry app. |
| `status` | Check whether the daemon is reachable and inspect its health. |
| `ops` | Show completed request counts and latency by caller and schema (`--since` reads history). |
| `read` | Send a contract `ReadRequest` (an absolute file path, or stdin) and print the `ReadReply`. |
| `write` | Send a contract `WriteRequest` (an absolute file path, or stdin) and print the reply. |
| `app` | Browse the signed registry and install, upgrade, inspect, or remove apps. |
| `cloud` | Connect to LastDB Cloud, list owned backups, schedule or undo deletion, manage snapshots, restore, billing and developer keys (`backup` alias kept). |
| `db` | Create and list databases on this node. |
| `upgrade` | Safely upgrade the installed LastDB release with verification and automatic rollback. |
| `service` | Install, restart, or take over the macOS LaunchAgent service for `lastdbd`. |
| `identity` | Display the home's 24-word BIP39 recovery phrase (`identity recovery-phrase`, terminal-only). |
| `telemetry` | Opt in or out of scrubbed Sentry crash reporting (`telemetry on\|off\|status`), and turn anonymous usage counts off (`telemetry usage off`; see [docs/privacy.md](docs/privacy.md)). |
| `dev` | Run isolated local developer nodes, loopback relay, and manifest checks (`dev up\|check\|down`). |
| `admin` | Diagnose or maintain a home. |

`lastdb read` and `lastdb write` take exactly the `/app/v6/read` and `/app/v6/write` bodies of
[the app API](docs/app-api.md), and print the reply exactly as the node sends it.
A write links a record's file with the `file` member of the mutation (an absolute path).

### Publish an app

From a clean Git checkout with `lastdb-app.json` (including canonical JSON-object
`dependencies`, `{}` when none), run `lastdb app publish --manifest lastdb-app.json`
from a home connected to LastDB Cloud (`lastdb cloud connect`) with an active
paid subscription (`lastdb cloud payment checkout`). The steps are the same for
DEV and PROD; `--env` only selects the registry and the LastDB Cloud service.
External developers need no AWS or S3 credentials:

- The node's own key signs the listing. LastDB derives it from the home's
  identity; no key file is involved. On first publish of an `app_id`, the
  registry claims that `app_id` and pins your root `publisher_key`; every
  published `(app_id, app_version)` pair is unconditionally immutable.
- Every published release requires a signed source tarball (`<= 5 MiB` gzipped).
  `lastdb app publish` automatically runs `git archive --format=tar.gz <HEAD>`,
  computes `tarball_sha256` and `size`, signs
  `{kind: "lastdb:app-tarball:v1", app_id, sha, tarball_sha256, size}` with your
  publisher or delegated CI Ed25519 key, and uploads it via
  `POST /v5/apps/{app_id}/tarballs` (where the Registry validates archive safety
  and stores it in S3) before listing on `POST /v5/apps/{app_id}/releases`.
- The account is the home's LastDB Cloud account. LastDB asks LastDB Cloud for a temporary
  developer API key, sends the publish with it and revokes it when the request
  ends. LastDB Cloud issues and accepts that key only for an active paid account
  (`lastdb cloud payment checkout`), and never accepts the home's device key
  for a publish.

Two options replace those defaults, in either environment. `--key-file <path>`
(or `--key-file -` for standard input) signs with the key in that file. A
developer API key in `--api-key`, in `LASTDB_CLOUD_API_KEY` or saved with
`lastdb cloud developer-key create --save` is sent in place of a temporary one.

To publish directly from CI without placing your node's `identity.key` or
running `lastdbd` in CI, mint a delegated CI publish key once on your connected
node with `lastdb app publish-key create [--app <app_id>]` and store the
returned `lastdb_pub_v1_...` token in CI as `LASTDB_PUBLISH_KEY` (or pass
`--publish-key -` on stdin). The token pairs a publish-only LastDB Cloud developer
key with an independent Ed25519 signing key delegated by your node's root
publisher key. Revoking the prefix (`lastdb app publish-key revoke <prefix>`)
stops that CI key immediately, and minting a replacement preserves the same
pinned root publisher key so existing users upgrade without `--accept-publisher`.

When the manifest sets `"audience": "private"`, `lastdb app publish` saves a
mode-0600 private list locator (`private:<env>:<account>`) under the managed
apps directory and prints that locator in the publish reply. `lastdb app install <app>`
and `lastdb app list <app>` check saved private list locators when `<app>` is not
on the public list, without storing raw private URLs in install receipts. Run
`lastdb app show <app>` (or `--save` to omit the raw URL) to inspect an owned app
and its list location.

To stop offering an owned app on one interface—or yank a single version—run
`lastdb app withdraw <app> --env prod --channel next --api-version 1 [--version <ver>]`.
The connected account authenticates the request using the same temporary
credential flow as publication. Without `--version`, withdrawal removes every
eligible version on that exact channel/API interface from both signed list
formats; with `--version <ver>`, only that version is yanked. Withdrawal does
not uninstall existing copies or delete app data, and a later publication starts
a new eligibility epoch.

For a compromised release or signing key, submit a root-signed revocation with
`lastdb app revoke <app> [--channel <channel>] (--version <ver> | --sha <sha> | --delegate-key <pubkey> | --publisher-key <pubkey>) [--reason <text>]`.
When `--channel` is omitted, `--delegate-key` and `--publisher-key`
automatically fan out across both `next` and `stable` and enforce/retract
app-wide across all channels (`--version` and `--sha` default to `next`).
Signed revocations travel in the v2 `releases.signed.json` catalogue: on the
next `upgrade` or background registry poll, an active installed copy matching a
revocation automatically rolls back to a safe retained `previous` release or
deactivates the app if none is safe. To rotate an owned app's root publisher key
without breaking unattended upgrades, sign a continuity handoff with
`lastdb app rotate-key <app> --new-key <pubkey>`; clients verify an unrevoked
rotation chain from the receipt's key to the new listing's key without needing
`--accept-publisher`.

Every manifest declares `dependencies` as an object mapping app ids to npm
version ranges, for example `{"people":"^1.0.15"}`, or `{}` when there are none.
Caret, tilde, exact versions, comparisons, wildcards, unions and npm's prerelease
rules are supported. A missing declaration, invalid range or self-reference is
an error before publication. Historical app-id arrays remain signed as written
and require presence without a minimum version. Indexer opt-ins are declared
separately with `indexers`; they do not become installation dependencies.

`lastdb app install org --channel next` resolves transitive dependencies
before Org. A compatible installed People stays in place. Any transitive
dependency that must be newly installed or changed is installed or changed
automatically in the same transaction, with no approval step; the installer
prints the versions it selects. `--accept-install` (or the interactive yes)
covers the install steps of an app you name on its first install. An upgrade
of an installed app (`lastdb app upgrade`, `--all`, and the background
updater) applies automatically, even when its install steps, access or
background followers change; `lastdb app upgrade` has no `--accept-install`.
A release that was rolled back after a failed check stays held until a newer
release or `lastdb app install <app> --accept-install`. Pass `--exclude-app <app>`
(repeatable) to refuse an app anywhere in the selected dependency closure. A
conflict, a cycle or an excluded app fails before activation and leaves the
app set unchanged. Other installed apps' requirements are checked before an
upgrade, rollback or removal. Implicit downgrades and channel or publisher
changes are refused. Before publishing, `lastdb app install --from-checkout <dir>`
installs an unlisted local checkout directory through the same managed pipeline.

Versioned publications use only the atomic signed
`/lists/v3/<channel>/api/<n>/releases.signed.json` list (`kind: registry.list`, under
the public or private tree), `/rank/v2/<channel>/api/<n>/rank.signed.json` for schema
and dependency ranking, and `/recommend/v1/<channel>/api/<n>/recommend.signed.json`
(`kind: registry.recommend`) for the apps that go together. Each tree is versioned by its
own document grammar. Each release
row carries the exact bytes of its publisher-signed `app.release` statement; a reader
verifies those bytes, then reads them, and skips a row it cannot verify or read. The catalogue
includes current eligible release history, signed key-rotation links, signed
revocations, and publisher-signed registry source tarball metadata
(`tarballs/<app>/<sha>.tar.gz`), which `lastdb app install` and
`lastdb app upgrade` fetch, verify, and unpack directly from S3 instead of
`git clone` (so private `"audience": "private"` apps install without GitHub
credentials on teammate machines). Versioned app releases bind an app version to
one source commit and publisher. Dependency resolution requires a current signed
catalogue, not cached history. Each `*.signed.json` bundle delivers `payload`
and `signature` in one atomic object, so a concurrent publication cannot mix the
payload of one document with the signature of another.

Browse public registry apps with `lastdb app search [query]`. `lastdb app
recommend` lists the public apps that go with the apps installed on this
machine: the registry signs which apps go together and why, and the CLI joins
that document with the local install receipts, so the registry never learns
what is installed. Scaffold a new
app with `lastdb app new <id>`. Check schemas with `lastdb app review`: the CLI
runs the advisor in-process, fetches and verifies the signed registry rank file
for `--env`, and orders similar schemas by rank (falling back to offline built-in
vocabulary advice when offline or before a rank file is published). `lastdb app
publish` and `--prepare` print the same advice as warnings plus the listing
links (dependencies, reads of other apps' schemas, and indexer opt-ins when
`indexers` is present); advice never blocks a publish.

Write each schema field once. In `schemas`, `fields` is an object from the
field name to an object with a required `type` and optional `key` (the field's
alternate-key or sort mark), `description`, `classifications`,
`interest_category`, and `version`. `record_keys` is required, and the layout
follows `record_keys.primary.kind`. `descriptive_name` can be left out; a blank
`descriptive_name` becomes the schema's local name. Names in the object are
stored in sorted order. The node computes the field hashes. The older form, a
`fields` array plus separate `field_*` maps and `schema_type`, is refused.

```json
{
  "name": "LastSecretIndex",
  "purpose_statement": "Index of the secrets this app stores.",
  "record_keys": { "primary": { "kind": "hash" } },
  "fields": {
    "secret_metadata_bucket_key": {
      "type": "string",
      "description": "Bucket that holds the secret metadata."
    },
    "secret_metadata_list_json": { "type": "string" },
    "secret_metadata_updated_at": { "type": "date_time" }
  }
}
```

### Share a database

Use [People](https://github.com/EdgeVector/people) to share a named database with verified
contacts and circles. TypeScript apps use `peopleClient` from
[`@lastdb/people-client`](https://github.com/EdgeVector/people/tree/main/client),
which ships with People, to create a share, seal or accept an invitation, and
get its stable database ID. It is not published to npm: import it from the
installed People app or pin People's Git commit, as its
[README](https://github.com/EdgeVector/people/tree/main/client#readme) describes. Use `@lastdb/app-sdk`'s data client to work with
the records.
[App SDK sharing guide](lastdb_app_sdk/README.md#set-up-sharing-with-people)

Personal and shared databases sync through signed log (AcceptEntry) and a
grant-gating relay. Connect a home with `lastdb cloud connect` (defaults to
`prod`; pass `--dev` for DEV). `lastdb cloud restore`, `lastdb cloud snapshot`, and
`lastdb cloud sweep` manage restore and relay checkpoints.
The personal database is sealed: the relay stores the
streams of every device of the owner and cannot read them, and a new device
or a restore needs only the recovery phrase
(`lastdb cloud restore --recovery-phrase-stdin --into <dir>`). The recovery
phrase discovers your owned cloud databases regardless of snapshot order.
Use `--database <id>` to select specific databases alongside Personal, or
to recover an ID missing from an older relay's snapshot inventory. Databases
shared with you still require their share links or re-invitation.

Use `lastdb cloud databases` to check the account, owned IDs and deadlines.
To schedule deletion of one cloud copy, repeat its full ID with
`lastdb cloud databases --delete ID --confirm ID`. Undo during the 30-day
window with `lastdb cloud databases --cancel-delete ID`. Permanent removal
ends cloud access for all members. Local copies stay on their devices.
A payment lapse alone does not authorize deletion.
[Account directory and recovery](docs/designs/relay-protocol.md#account-directory)

Each write goes into the
spool of accepted writes, is signed as the next entry of its device's stream,
and is applied on the other devices by the store's last-writer stamp, so the
later edit wins. A snapshot of the store's own files, named by a signed
`snapshot` entry, is the checkpoint: a restore installs the newest one and
reads only the entries after it (`lastdb cloud snapshot` takes one now). The
relay keeps one snapshot, the entries after it and the files they name: after
each snapshot the node sweeps every other stored file (`lastdb cloud sweep`
sweeps now). See the
[home on disk](docs/home-format.md),
[personal database design](docs/designs/personal-database-signed-log.md),
[signed log on the local machinery](docs/designs/signed-log-on-local-machinery.md),
[cloud API](docs/designs/cloud-api.md) and
[relay protocol](docs/designs/relay-protocol.md).

### Downstream submodule pointer policy

A downstream repo must pin its submodule of this repository to a commit
reachable from `EdgeVector/lastdb` `origin/main`. Do not deploy off-main,
cherry-picked, or dangling commits through a submodule gitlink; land the change
through a normal PR first, then bump the submodule pointer to that merged
commit.

## Why the monorepo (and what disappeared with it)

Before 2026-05-13 these crates lived in four repos with a diamond-shaped
git-rev dep graph. Two cron bots ran every 2h to keep revs in lockstep
(~4h end-to-end cascade lag) because cargo would otherwise compile two
copies of `fold_db` whenever revs drifted (the "dual-fold_db trap").
Path deps in a single workspace make that trap mathematically
impossible.

What got deleted with the migration:

- The cross-repo bump-cascade bot (3 workflows across 3 repos)
- A CI lint enforcing single-line `rev = "..."` pins
- ~80 lines of "dual-fold_db trap" warning comments
- Cross-repo Cargo `[patch]` workarounds for `fold_db`
- Three separate CI workflows (replaced by one)

What got deleted later (Mini-only cutover, 2026-07-12):

- Desktop/Tauri node and DMG release train (restore:
  `archive/desktop-dmg-pre-removal`)
- In-tree `file_to_markdown` product path as an active shipping surface

## Workspace dependencies — how they resolve

The root `Cargo.toml` declares `[workspace.dependencies]` with **path
deps** for every internal crate (`fold_db`, `observability`,
`schema_service_*`, …). Member crates pull them via
`fold_db = { workspace = true }`. Cargo unifies path deps by definition
— `cargo tree -i observability` shows one entry. **No `[patch]` section.**

## Observability conventions

When you touch any `tracing::*!`, `tokio::spawn`, `reqwest::Client::new()`,
or sensitive-field log site, `scripts/lints/source_lints.py` enforces these rules in CI:

- **Structured fields** — `tracing::info!(field = %value, "msg")`.
- **Redaction** — `password / token / api_key / secret / auth_token / email / phone / ssn` MUST go through `redact!()` / `redact_id!()`. Override per-line: `// lint:redaction-ok <reason>`.
- **`tokio::spawn`** — chain `.instrument(Span::current())` or `.in_current_span()`. Bare spawn fails CI.
- **Outbound `reqwest`** — every `Client::new() / ::builder() / ::default()` needs a comment within 3 preceding lines: `propagate / loopback / skip-s3 / skip-3p`.

## Predecessor crates and archives

Pre-Mini crates (`fold_db`, `schema_service`, `fold_db_node`, and
`file_to_markdown`) were consolidated into `EdgeVector/lastdb`; their legacy
repositories are archived and not used for active work.

Desktop/Tauri/DMG product code is also archived on branch
`archive/desktop-dmg-pre-removal` in this monorepo — not a live product path.

## License

Apache-2.0. See [`LICENSE`](LICENSE). Vendored third-party code under
`vendor/` keeps its own license files.
