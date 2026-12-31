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
- **Codex and MCP:** `lastdb mcp` connects an agent to LastDB and its installed apps.
- **App API:** [docs/app-api.md](docs/app-api.md), with the OpenAPI contract in `contracts/snapshots/lastdb-app-api.openapi.json`.
- **Contribute:** the [EdgeVector contributing guide](https://github.com/EdgeVector/.github/blob/main/CONTRIBUTING.md) says how to report a problem or ask for a change. [CONTRIBUTING.md](CONTRIBUTING.md) says how to build from source and what CI checks.
- **SDKs:** TypeScript [`@lastdb/app-sdk`](lastdb_app_sdk/README.md) and Rust [`lastdb_app_client`](lastdb_app_client/README.md).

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
- Apple Silicon Macs are the supported platform. Linux (x86_64 and aarch64) is a
  [preview](docs/install-linux.md) with no app sandbox. Intel Macs and Windows are not supported yet.
- Stay on the **stable** channel, the default for a Homebrew install
  (`lastdb upgrade --status` shows `Channel: stable`). The nightly channel changes every day.
- `lastdb upgrade` never changes a home in place across a home format change.
  It refuses that release and keeps your current build and data.
  What stable promises, and what it does not: [docs/stability.md](docs/stability.md).
- [lastdb.com/docs/support](https://lastdb.com/docs/support) says what to attach to a bug report. Account, billing, data and privacy questions: support@lastdb.com.
- Ask questions in [GitHub Discussions Q&A](https://github.com/EdgeVector/lastdb/discussions/categories/q-a) and share what you build in [Show and tell](https://github.com/EdgeVector/lastdb/discussions/categories/show-and-tell); report bugs and developer friction in [GitHub issues](https://github.com/EdgeVector/lastdb/issues/new/choose).
  Report security problems as [SECURITY.md](SECURITY.md) describes.

## Install on an Apple Silicon Mac

Install LastDB, write your first record and read it back in under one minute.

> **Alpha platform support:** LastDB alpha is supported on **Apple Silicon macOS (`aarch64-apple-darwin`)**. Linux on x86_64 and aarch64 is a [preview](docs/install-linux.md): it has nightly builds and automatic updates, and installed apps are not sandboxed. Intel Macs and Windows are not supported in alpha.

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
├── Package.swift               # SwiftPM entry (LastDB iOS/macOS SDK)
├── swift/                      # LastDB Swift SDK sources + UniFFI bindings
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

## Build

[CONTRIBUTING.md](CONTRIBUTING.md) lists the prerequisites and the checks CI runs.

```bash
cargo build --workspace
cargo clippy --workspace --lib --bins --locked -- -D warnings
cargo fmt --all
```

Default product scope (no `--workspace`) is the Mini-related members in
`default-members` (includes `lastdb_node`, `fold_db`, schema crates, etc.).

## Local development

### Build a LastDB app

Use [the app developer guide](docs/develop-app.md) to scaffold a TypeScript app,
run it on an isolated node, and publish the same checkout to the App Registry.

### Multi-node development

`lastdb dev up --preset org` starts a local org. Use `lastdb dev exec writer -- <command>`
to run your app on a particular node. The [developer SDK guide](lastdb_app_sdk/README.md#run-a-local-org)
covers the People preset, offline edits, the shared database ID and resuming a session.

## Observability conventions

`lastdb ops` shows the total and the single slowest measured request by caller,
client and route for record reads and change feeds. Use `lastdb ops --since 10m`
for recent minutes, or add `--json` to read `calls[].read_phases`. Older
history has no phases. Compare `total.reads` with the call count for coverage.

The four durations cover socket receive, execution (including validation and
waiting during dispatch), reply encoding and socket send. They exclude the
initial worker queue. Encoding covers successful response serialization.
Worker CPU overlaps these phases and excludes work on other threads.
`cpu_samples` counts readings with a worker CPU measurement. A large gap
between elapsed and CPU time can include locks, I/O and scheduling delays.
`response_bytes` counts encoded body bytes even when delivery fails.
`send_errors` counts failed sends independently of HTTP status.

On macOS, an app can label a dedicated client with a `.foreground` suffix
for a read or change check that a user is waiting for. Use the ordinary
client for scheduled work and polling. This label affects scheduling only.
The managed LaunchAgent permits user-initiated work and the daemon sets
its workers to utility priority outside the marked request.

When you touch any `tracing::*!`, `tokio::spawn`, `reqwest::Client::new()`,
or sensitive-field log site, `scripts/lints/source_lints.py` enforces these rules in CI:

- **Structured fields** — `tracing::info!(field = %value, "msg")`.
- **Redaction** — `password / token / api_key / secret / auth_token / email / phone / ssn` MUST go through `redact!()` / `redact_id!()`. Override per-line: `// lint:redaction-ok <reason>`.
- **`tokio::spawn`** — chain `.instrument(Span::current())` or `.in_current_span()`. Bare spawn fails CI.
- **Outbound `reqwest`** — every `Client::new() / ::builder() / ::default()` needs a comment within 3 preceding lines: `propagate / loopback / skip-s3 / skip-3p`.

## License

Apache-2.0. See [`LICENSE`](LICENSE). Vendored third-party code under
`vendor/` keeps its own license files.
