# AGENTS.md — EdgeVector/lastdb monorepo

**Read `CLAUDE.md` in this directory first.** It is the single instruction file
for this repo — build commands, the local agent loop, and the standing
rules — and every agent (Claude, Codex, or otherwise) should follow it.

The one thing worth repeating here, because getting it wrong invalidates a
whole design before a line is written:

> **LastDB is Dynamo-style NoSQL, NOT a table/SQL database.** No WHERE-style
> field filter, no JOIN. Point get by exact key is O(1); a range under one hash
> is O(log M). One whole-schema read exists: a paged listing of a schema's
> primary keys (`keys_only`, `docs/app-api.md`), followed by reads by key. A schema is a
> catalog, not a table. Each primary key holds one record: all fields of the
> schema in one stored value. A field marked as an alternate key finds that same record.

Before designing or planning anything against LastDB, read the data model box
at the top of `CLAUDE.md` and the app API contract in `docs/app-api.md`. If a
code comment disagrees with them, they win; fix the comment.

`docs/app-api.md` is the app
API contract. This repository keeps only documents that CI checks or that the product or a
contract names. Design documents and notes do not live here. Read a
removed page with `git show 13a2cf188:<path>` or `git show e9d0c713a:<path>`.

Public text in this repository does not name people, private records, or particular
machines or installs: state the rule itself. The required `generated-evidence` check
fails on them (rule `internal-process-note` of the shared
[public-boundary policy](https://github.com/EdgeVector/.github/tree/main/public-boundary)).

Unshipped protocol drafts, spikes, and pre-activation cloud designs stay out of this
public repository. Wire contracts and design docs enter it only when approved for
`lastdb_node` implementation.

## Signed log and sharing (cloud API v3)

The unsigned mutation log, proposal log, and snapshot path are retired.
Read `docs/designs/relay-protocol.md` before
changing sync, AcceptEntry, or relay code. Grants live only as signed chain
entries; relays gate access from publisher-signed grant entries (and list a writer's device streams with `log/streams`, gated like an all-devices `log/read`). The personal database has a snapshot: the native files of the store plus a publisher-signed `snapshot` entry on its own stream (`docs/designs/relay-protocol.md`); the old cloud snapshot is gone. DEV proofs run in
`.github/workflows/log-sync-proofs.yml` against in-repo `reference_relay`.

### Reference relay ceiling

`reference_relay` is strictly a single-process,
local-filesystem harness for `lastdb dev` and isolated CI proofs. Never add
multi-tenant auth, billing/eligibility, durable cloud object-store backends
(S3/R2), horizontal scaling, or fleet GC to `reference_relay`. Those belong to
the hosted LastDB Cloud service, which is not in this repository. `scripts/lints/source_lints.py`
(`_check_reference_relay_ceiling`) enforces its `Cargo.toml` dependency
allowlist and scans `reference_relay/src/` for cloud/AWS markers.

Since 2026-12-14 (the clean-slate protocol)
the check `log-sync-proofs-complete` of that workflow is not a merge gate: its ruleset
on main is removed, and a pull request that rewrites the sync protocol merges while the
proofs are red. The check stays a release gate: the nightly and the stable release are
cut only from a commit where it passed (`scripts/release/nightly_plan.py`). It passes
when every proof in scope passed, and when the change touches no file of the proofs.
The files in scope are one list, in job `scope` of the workflow. Rewrite or delete a
proof there together with the protocol it proves.

The cloud matches the local store. For a personal database the relay
holds the newest snapshot, the entries after its positions, and the files they name.
After each snapshot the node asks the relay to drop what it covers (`log/trim`) and then
sweeps every stored file that nothing names (`blob/list`, `blob/drop`; `lastdb cloud
sweep` asks for a sweep now). While a new snapshot uploads, the relay holds the old and
the new one, and at no other time. The proof (`scripts/operations/personal_proof_sweep.py`,
step 23 of `personal_database_proof.py`, reference relay and DEV relay) fails when the
relay holds a file that the newest snapshot and the entries after it do not name, and when
the cloud is above the local store plus the stated allowance. Keep that invariant: a
change that stores a file on the relay names it in an entry or in a snapshot manifest.

## Code size limits (CI fails a PR that breaks them)

Source file: 400 lines. Function: 100 lines. CI checks
only the files and functions your PR touches. A new file or function over the
limit fails. A file or function already over the limit may grow by at most 10
lines per PR, so put new code in a new module or helper. Aim lower than the
limit. Full rule: `CLAUDE.md`, section
"Code size limits".

## No tests

This repository has no unit or integration test suite. Do not write, restore, or
add tests or test coverage requirements. Use format, syntax, type, lint, and
product build checks. The only test-like checks are the CI product operations
below; each one is limited to the files it names.

### Hosted DEV database logs (2026-12-18)

One relay serves personal, organization and shared databases.
Keep the signed grants and proposal rules. On the configured hosted DEV
endpoint, upload database snapshots and each stream's cloud logs to R2
through the same signed upload and confirmation process. Attachments stay
on the file route. The node signs `attachment/*`; `blob/*` is the earlier name of those routes, kept for earlier nodes. Enrollment has the service store or confirm the signed creation with `cloud-log/create`, never `log/append`. A new DEV database needs no private-only mode,
storage key or per-owner enrollment. Preserve previously bound storage and
never silently convert a marked home.

Use disposable DEV nodes and synthetic records to verify owner, writer,
submitter, reader and recovery behavior. Verify storage placement as well
as record delivery. Keep PR jobs offline, leave every real home unchanged and leave
production and releases alone. The isolated proof rules below apply to
the earlier marked-home format and its dedicated commands.

### Scoped extension for isolated direct R2 owner recovery (2026-12-17)

The approved operation uses the `direct-r2-dev` feature and generated data.
Its entry points are `lastdb_node/src/bin/direct_r2_genesis_proof.rs` and
`lastdb_node/src/bin/direct_r2_restore_proof.rs`, their Cargo declarations
and the opt-in direct R2 code under `lastdb_node/src/log_sync/`.
The first bundle uses the feature-gated `write_direct_r2_fixture_record`
helper and its re-export in `lastdb_node/src/exec.rs`,
`lastdb_node/src/exec/app_api/mod.rs` and `lastdb_node/src/exec/app_api/write.rs`.
This permits one generated schema and record through the normal owner API.
The existing `.github/workflows/ci-required.yml` may compile and lint these
targets and stage and reopen the initial snapshot and first bundle offline
in fresh temporary homes. PR jobs must have no live provider access.

Live qualification runs only from reviewed main through the protected
DEV environment in the private infrastructure repository. Use one disposable
owner and database, two distinct writer devices and a fresh third device
restored from the generated owner key. Limit the run to bounded publication,
polling, reconciliation and recovery. Verify consecutive file indexes with
unequal mutation counts, stop at a genuine miss, and compare restored
positions with the writers' confirmed positions.

A one-device first step was added on December 17. The opt-in
`lastdbd --direct-r2-dev` command stages a new disposable owner, one snapshot
and one record. Public CI builds can only stage offline. The protected DEV
workflow in the private infrastructure repository can build the daemon from
reviewed main for one approved local run. Verify the run and artifact before
binding its new owner. Publish once, restore into an empty home on that Mac
and compare the record and file position. This leaves the multi-device
milestone separate and changes no installed service.

A running DEV feature exists in addition to the one-shot command.
Every build holds Direct Sync and selects it on a fresh DEV home
(no `--sync-mode r2` opt-in). An enrolled classic-relay home moves to Direct
Sync by itself when its environment has a read origin: each node publishes a
fresh snapshot of its local databases and keeps the relay copy unchanged
(owner decision, 2026-12-27). `--sync-mode r2` resumes a marked home. Use normal DEV enrollment, signed v5 creation and
per-object admission. Only the service publishes the discovery files.
Clients publish signed, encrypted facts and verify them on read. Release
builds hold Direct Sync so that one release can use either cloud storage
(owner decision, 2026-12-27). Production has a read origin too, so a production
home moves when it installs a release that names it (owner approval,
2026-12-27). A moved home cannot run an older release. PR builds stay offline.
Current clients no longer opt into classic hosted `log/streams` discovery
(`x-lastdb-discovery: v1`); relay homes list with grant-admitted signed
`log/streams`, and Direct Sync homes use the service-published discovery
files (relay-removal phase 2c).

### Scoped extension: live DEV Direct Sync proof (Wave 4)

The Direct Sync clean cutover applies to fresh DEV homes. The live
multi-journey proof authorizes only:

- `scripts/operations/direct_sync_dev_proof.py`
- `scripts/operations/direct_sync_dev_nodes.py`
- `scripts/operations/direct_sync_dev_journeys.py`

The protected main DEV frame relay proof workflow may invoke the
orchestrator against live DEV with `--daemon`, `--cli`, `--relay-url`,
`--read-origin`, `--revision`, and `--output`. Binaries must be built with
`--features direct-r2-dev` on protected main by an approved workflow (the
protected Direct Sync Mac workflow, or the protected main DEV frame relay
proof / deploy workflows in the private infrastructure repository). Synthetic identities and generated data only. Never log
recovery phrases, share-link tokens, presigned URLs, or secrets. Do not
wire this proof into PR CI.

A maintainer may also run the same orchestrator on their own machine with the
binaries of a protected Direct Sync Mac workflow run on `main` (owner decision,
2026-12-27). Verify the binaries against that run's manifest first. The run
uses only the orchestrator's temporary homes under `/tmp` and synthetic
identities, with no cloud, GitHub or production credentials in its
environment, and writes its output outside Git. It helps to find failures
sooner. The protected workflow's result stays the acceptance evidence.

Keep all credentials in the approved secret system. No real or existing
home, customer data, production access, live load, pruning, release changes
or additional test targets are authorized by this scope.

### Scoped extension: record home product proofs

The record model plan (#911, item 9) added a proof in CI on a fresh home with a
synthetic seed, with product operations, latency comparisons and `benchmark-complete`.
The proofs run the public CLI and daemon on fresh generated homes.
This authorizes only:

- `scripts/operations/record_home.py`
- `.github/workflows/record-home.yml`
- the `record_home` job in `.github/workflows/ci-required.yml`

The same limits apply: CI only, generated data, no copy of a real home. Keep every other test target retired.

### Scoped extension: pinned-nightly upgrade, rollback and format refusal

PR #2103 added the pinned-nightly compatibility operation.
The existing macOS upgrade job in `.github/workflows/upgrade-proof.yml` runs
`scripts/operations/pinned_home_proof.py` against a fresh synthetic encrypted
home on a hosted Apple Silicon runner. It verifies the pinned archive. When the
candidate opens the pinned home format, it upgrades to the candidate, writes a
record, rolls back, and reads back both records. When the candidate opens a
newer home format (format 20 against the format-16 pin), it proves that the
upgrade is refused and the home is unchanged.

This scope covers this CI operation and its step in the existing job. It
does not authorize more test targets, local runs, access to a real home, or a release.

### Scoped extension: sharing CI and daily integration

CI always checks that sharing works. Live cloud work runs daily, not on every push.

The fresh-home record/Share/Files product operation runs on every required CI
invocation, without a path-based skip. Live signed invitations and recipient
registration use the accepted-main DEV product operation.
The existing four-case LastDB–LastDB Cloud DEV suite runs daily, not on every push.
Hourly owned-scope cleanup remains separate from the daily product result.
Cloud work stays serialized, isolated from pull-request code, and within the
existing source-gate, owned-scope, credential, retirement and cleanup limits.
These checks do not substitute native multiwriter sync for app invitation proof.
No runtime proofs against a real home and no unrelated test restoration.

### Scoped extension: developer quickstart and SDK compatibility

This covers the executable developer guide, the reference-app CI operations,
the SDK publication compatibility check, and registry preflight.
The existing macOS `dev_session` job in `.github/workflows/log-sync-proofs.yml`
runs `scripts/operations/dev_session_quickstart.py` from a clean, generated
checkout. The operation installs the public SDK, follows the documented schema
edit, runs preflight, and installs through a local signed catalog before reading
back a synthetic note. Its CI-only binary pins an ephemeral catalog key.
It uses disposable local homes and does not publish or touch a real home.

The SDK release and stable qualification workflows may exercise packaged SDK
consumers on isolated nodes with synthetic records through the existing
release scripts. The no-tests policy applies outside these scoped operations.

### Scoped extension: stable release qualification

The release flow runs in CI. Its gate is a smoke test that runs the release and
finishes in under 10 minutes; it does not wait out a fixed period. The stable
and nightly workflows build, probe and publish `aarch64-apple-darwin` and, as a
preview, `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`. The smoke
test runs the signed, notarized macOS bundle on a macOS arm64 runner. Homebrew
installs only the macOS build. The updater proof runs on each target.

This authorizes the release smoke test in
`.github/workflows/stable-release.yml`,
`scripts/release/stable_plan.py`, `scripts/release/stable_tap.py`,
`scripts/release/stable_publish.py`,
`scripts/release/nightly_package.py`, and its packaged-program helpers
`scripts/release/nightly_probe.py` and `scripts/release/packaged_sdks.py`. They use only fresh generated CI homes and public packaged
programs.

Keep all other test targets retired. No local benchmarks or runtime proofs
against a real home.

CI does not publish app listings (since 2026-11-16). The client
installs an app from any signed list in its supported API range, so a new
LastDB API number does not need a new listing. A CI republication also carries
no `access` declaration, which the installer refuses for an app that ran
restricted. The stable release does not call `POST /v1/ci/apps` or
`POST /v1/ci/authorize`. `scripts/release/stable_app_publish.py` and
`.github/workflows/app-compatibility-publish.yml` are removed.

LastDB does not install apps as part of its CI; each app runs LastDB in its
own CI (since 2026-12-07). LastDB CI
and the release gates do not read the app lists, and they do not install apps
from the registry. Each app proves itself on a LastDB build in its own
repository. The `people_reference_sharing` job, which ran People's sharing
checks from a People checkout, is removed: the app contract conformance check
proves the shared database behaviors with LastDB's own shared database proof
(next section). Do not add it back. The former
installed-apps and app-install-smoke workflows (removed in #2307 in favor of
`.github/workflows/upgrade-proof.yml` and per-app repository CI), the
`installed_app_gate` job, and the stable release jobs `app-compatibility`
and `listed-apps` are removed. Do not add them back. The smoke test (job
`smoke`, `scripts/release/stable_plan.py smoke`) still has to pass before a
Homebrew promotion.

LastDB CI installs no registry apps. The upgrade proof
(`.github/workflows/upgrade-proof.yml`, `scripts/operations/upgrade_apps_proof.py`)
still proves that `lastdb upgrade` rolls back from a build that breaks an
installed app. It installs a sample app of this repository
(`scripts/operations/upgrade_proof_sample_app.py`) with `lastdb app install`
from a signed local registry: a folder signed by keys made for the run. It
reads no registry and no app repository.

Listings already signed by the former CI publisher key stay valid. An owner
can still publish over one of those listings with the owner key. That rule is
`authorized_transition` in
`lastdb_node/src/bin/lastdb/app_registry_index/transition.rs`, and the pinned CI
publisher keys stay in `lastdb_node/environments.json` (prod) and runtime DEV
config (`LASTDB_DEV_ENVIRONMENTS_JSON` or
`~/.config/lastdb/dev-environments.json`).

### Scoped extension: app contract conformance

LastDB and its apps have no circular build dependencies. LastDB keeps a contract
and checks it; each app checks that it is compatible with LastDB.

The app contract is the only thing LastDB and an app share. It has two parts:

- The shape of the app API: the `lastdb_api` contract crate, generated as
  `contracts/snapshots/lastdb-app-api.openapi.json` and gated by the `contracts`
  job (within one `APP_API_VERSION` what exists never changes; a change to
  something that exists, or a removal, requires a higher `APP_API_VERSION` in the
  same PR).
- The behaviors an installed app may rely on: `APP_BEHAVIORS` in
  `contracts/lastdb_api/src/behaviors.rs`, copied into
  `contracts/snapshots/lastdb-api-surface.json` as `app_behaviors`.

This authorizes the conformance check: `.github/workflows/app-contract.yml`
(job `app_contract` of `ci-required`, on every PR and main push with no path
filter), `scripts/operations/app_contract_conformance.py` and
`scripts/operations/app_contract_cases.py`. It runs every behavior on one real
node with a sample app that those scripts define, after a start, a clean
restart and a crash. The `shared-` behaviors need several nodes and a relay.
Their case is `scripts/operations/shared_database_proof.py`, which the same
script runs on a `reference_relay` built in the job. The nightly release and
the stable smoke test run the one-node behaviors on the packaged bundle (a
bundle has no relay). The upgrade proof runs them on the build that refuses
reads through an alternate key and requires the check to fail there.

Rules:

- LastDB CI does not install or run an app, and this repository holds no list
  of apps. An app proves itself on a released LastDB in its own repository.
  No required job checks out an app repository. One checkout of an app
  repository remains: job `shared_nodes` of
  `.github/workflows/log-sync-proofs.yml` reads the People developer preset
  for `lastdb dev up --preset org`. It proves the `lastdb dev` command, it
  runs no People code, and it is still under review. Do not add another.
- Every behavior has exactly one case of the same id, and the check fails on
  a behavior without a case and on a case without a behavior.
- Within one app API version a behavior is only added or made sharper. A case
  does not change what it expects. A change that breaks or removes a behavior
  needs a new `APP_API_VERSION`. There is no supported range: a node binds only
  apps that declare its `APP_API_VERSION`.
- When an app breaks on a build that passed this check, the fix on the LastDB
  side is always the same two steps: add the missing behavior to
  `APP_BEHAVIORS` (or make an existing one sharper), and add its case. Do not
  add the app, or a copy of its code, to LastDB CI.
- `lastdb upgrade` keeps its check of the installed apps and its rollback.
  That is product behavior on the user's machine, not a build dependency.

### Scoped extension: Schema Advisor in the lastdb CLI

Schema Advisor is built into the lastdb CLI rather than shipped as
a separate registry app. This authorizes `lastdb app review|search|recommend|new`,
publish-time advice/links printing, the README/SDK pointers, and the CI proof:

- `scripts/operations/app_advisor_proof.py`
- `.github/workflows/app-advisor.yml`
- the `app_advisor` job in `.github/workflows/ci-required.yml`
- `examples/schema-advisor/`

The proof runs the CI-built CLI against the bundled examples and a temporary
signed catalogue made from a local sample app. For `recommend` the proof also signs a
recommendation document and writes one install receipt. For the `tag:` and `category:`
search tokens it signs a store document. Check both stable and next
with a fresh DEV key. No live registry, real user data or unit tests.

### Scoped extension: embedded node proof (2026-12-09)

The embedded node leaves the shipping daemon unchanged. Two CI checks cover
the in-process build. Neither uses a real home, a secret, or a paid Apple
service.

This authorizes only:

- `lastdb_ffi/src/bin/embedded_proof.rs`
- `lastdb_ffi/src/bin/social_proof/`
- `lastdb_ffi/src/bin/pairing_ffi_proof.rs`
- `scripts/operations/pairing_ffi_proof.py`
- the `embedded_node` job in `.github/workflows/ci-required.yml`
- the embedded pairing leg of the `pairing_proof` job in `.github/workflows/log-sync-proofs.yml`
- `.github/workflows/embedded-ios.yml`
- `.github/workflows/swift-sdk.yml` (XCFramework + SwiftPM build; see the Swift SDK extension below)

`embedded_node` builds `lastdb_ffi` with `--features embedded` on the existing
Linux runner and runs both proofs. `embedded_proof`: one device writes a
record, and a second device of the same identity is behind the relay's trim.
In-process catch-up installs the snapshot, and the other device's record is
readable. `social_proof`: a new node returns its recovery phrase, creates
Family and Friends from the phone sample setup (`lastdb_ffi/fixtures/phone-setup-v1.json`), writes a photo and a post, and
restores a fresh home from the phrase. An open with no relay writes no
device id until `deviceId`, which stores `log-sync/device-id`; the restored
home stores a different id. The phrase is never printed. Neither proof sleeps.

`pairing_proof` also builds that FFI binary and runs `pairing_ffi_proof.py`.
A daemon exports. The FFI process imports, reads the personal database, and
cancels a second session. The seed stays in the FFI process. The proof does
not sleep.

`embedded-ios.yml` remains as a manual `workflow_dispatch` entry point that
runs the shared XCFramework script. Pull request and main validation for the
Apple embedded build moved to `.github/workflows/swift-sdk.yml`.

### Scoped extension: Swift SDK XCFramework and SPM (2026-12-26)

Ship an idiomatic Swift package (`LastDB`) on top of `lastdb_ffi` (`--features
embedded`) so iOS 17+ and macOS 14+ apps can depend on LastDB through Swift
Package Manager without a Rust toolchain.

This authorizes only:

- `Package.swift`
- `swift/` (thin SDK sources, committed UniFFI Swift bindings, `VERSION`, README)
- `scripts/swift/build_xcframework.sh`
- `scripts/swift/package_check.py`
- `scripts/swift/write_package_checksum.py`
- `scripts/swift/verify_package.py` (compile and link a separate consumer; does not run it)
- `scripts/swift/publish_release.py`
- `.github/workflows/swift-sdk.yml`
- `.github/workflows/swift-sdk-release.yml`
- `docs/runbooks/swift-sdk-release.md`
- the shared script use from `.github/workflows/embedded-ios.yml`

`swift-sdk.yml` builds `LastDBFFI.xcframework` (iOS device, iOS simulator,
macOS Apple Silicon) with UniFFI bindings, checks binding drift, and runs
`swift build` for the `LastDB` product. Debug profile on PRs. No secrets and
no sleeps. `package_check.py` validates layout on Linux without an Apple
toolchain. `swift-sdk-release.yml` publishes `LastDBFFI.xcframework.zip` to a
`swift-v*` GitHub Release for the SPM `binaryTarget`.

Keep every other test target retired.

### Scoped extension: signed snapshot round trip — RETIRED (cloud API v3)

Snapshot roundtrip DEV CI and `snapshot_gate*.py` were removed with the
unsigned mutation log. The personal snapshot (native files, manifest by digest,
`snapshot` entry) is proved by `scripts/operations/personal_database_proof.py`
(steps 11 to 14), job `personal_nodes` of `log-sync-proofs.yml`.

## Cursor Cloud specific instructions

Owner byte backup and its PROD restore workflow are gone. The personal database is a signed log with no grants: every device of the
owner signs its own stream with the one node key, every payload is sealed before it is signed, and a grant-gating relay stores the
streams. The signed entries come from the spool of accepted writes (each commit lands there before the caller is told), and the
entries of the other devices are applied through the store's last-writer stamp, with one head row for each stream in the store. The
order value of an entry is the time of the commit; the later edit wins. The relay copy is the backup, and reading it is how a second
device or a restore catches up. A home captures into the spool exactly when something sends it: keep it that way.
A snapshot is the checkpoint: a restore installs the newest one and reads each stream after its position. A home that held data before it began to sync keeps a copy of its files as it starts, publishes that copy as its first snapshot, and sends no spool entry before that snapshot is named. The files are the store's own, already encrypted, and are never sealed again. No dual readers, feature flags, or migration paths.

The image already has Rust (`rust-toolchain.toml`, 1.96.1) and Node 22.
`install` adds Ruby and the pinned
tree-sitter packages (`tree-sitter==0.23.2`, `tree-sitter-rust==0.23.2`), then builds `lastdb` / `lastdbd` and
`lastdb_app_sdk`. `start` runs `lastdbd` in tmux session `lastdbd_dev` against
`$HOME/.lastdb-dev` (leave `~/.lastdb` alone).

- Health: `target/debug/lastdb --data-dir ~/.lastdb-dev status` (exit 0 when
  `<home>/owner.sock` answers).
- Prove a write with a keyed read: `lastdb read <abs path>` (or stdin) with a
  contract `ReadRequest` that names one `key`. A read names a key or a range.
- Do not pass `--all-features`.
- Checks for this repo: `cargo fmt --all -- --check`,
  `cargo build --locked -p lastdb_node --bin lastdb --bin lastdbd`, and
  `npm run typecheck`, `npm run lint`, and `npm run build` in `lastdb_app_sdk`.
