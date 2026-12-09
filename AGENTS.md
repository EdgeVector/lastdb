<!-- last-stack:generated-evidence:start (managed by last-stack setup; edits inside are overwritten) -->
## Keep raw output outside Git (Tom, 2026-10-23)

- Do not commit raw logs, samples, request/reply dumps, generated receipts, or compressed copies.
- Use the CI summary and artifacts as the validation record. Link the run in the PR.
- Do not create a separate report or `artifact.json` for routine CI. This rule replaces older proof-file requirements.
- Keep useful source scripts and durable design conclusions in Git. Optional evidence files have a cap of 10 files and 100,000 bytes per PR.
- CI keeps raw output in the runner's temporary directory. Other output uses a unique directory outside Git. Use `LAST_STACK_EVIDENCE_ROOT`, or `${XDG_STATE_HOME:-$HOME/.local/state}/last-stack/artifacts/<repo>/`.
- CI records the source revision, download URL, checksum, and expiration. Archive selected results when long retention is necessary.
- Keep secrets out of all output. Verify retained output before cleanup.
- Keep the required `generated-evidence` check and output ignores. Do not evade the check. Product-data exceptions require an exact path and reason in the accepted base policy.

Policy: https://github.com/EdgeVector/.github/tree/main/generated-evidence.
<!-- last-stack:generated-evidence:end -->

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

Before designing or planning anything against LastDB, read the brain records:

- `concepts-lastdb-canonical-model` — CANONICAL (schema → record → file blob,
  named keys, keyed reads and the key listing). If a code comment disagrees with
  it, it wins; fix the comment.
- `concepts-lastdb-agent-access-model` — day-to-day do / don't rules.

The docs folders were removed on 2026-11-02. `docs/app-api.md` is the app
API contract. `docs/home-format.md` describes the format 16 home on disk as
built: the files, the rows, and what travels in a snapshot. Update it in the
same PR as a change to the home. `docs/designs/` keeps designs for work in progress. Read a
removed page with `git show 13a2cf188:<path>`.

Unshipped protocol drafts, spikes, and pre-activation cloud designs stay in Brain or private
`EdgeVector/lastdb-infra`. Wire contracts and design docs enter public `EdgeVector/lastdb`
only when approved for `lastdb_node` implementation.

## Signed log and sharing (cloud API v3)

The unsigned mutation log, proposal log, and snapshot path are retired.
Read `docs/designs/cloud-api.md` and `docs/designs/relay-protocol.md` before
changing sync, AcceptEntry, or relay code. Grants live only as signed chain
entries; relays gate access from publisher-signed grant entries (and list a writer's device streams with `log/streams`, gated like an all-devices `log/read`). The personal database has a snapshot: the native files of the store plus a publisher-signed `snapshot` entry on its own stream (`docs/designs/relay-protocol.md`); the old cloud snapshot is gone. DEV proofs run in
`.github/workflows/log-sync-proofs.yml` against in-repo `reference_relay`.

### Reference relay ceiling

`reference_relay` (see `reference_relay/README.md`) is strictly a single-process,
local-filesystem harness for `lastdb dev` and isolated CI proofs. Never add
multi-tenant auth, billing/eligibility, durable cloud object-store backends
(S3/R2), horizontal scaling, or fleet GC to `reference_relay`—those belong
exclusively in private `EdgeVector/lastdb-infra`. `scripts/lints/source_lints.py`
(`_check_reference_relay_ceiling`) enforces its `Cargo.toml` dependency
allowlist and scans `reference_relay/src/` for cloud/AWS markers.

A pull request merges only when the check `log-sync-proofs-complete` of that
workflow passes (ruleset `log-sync-proofs-required` on main). The check reports
on every pull request. It passes when every proof in scope passed, and when the pull
request changes no file of the proofs. The files in scope are one list, in job `scope`
of the workflow: add a path there when a proof starts to depend on it. Do not merge
around a red proof; fix the cause or the proof.

The cloud matches the local store (Tom, 2026-11-24). For a personal database the relay
holds the newest snapshot, the entries after its positions, and the files they name.
After each snapshot the node asks the relay to drop what it covers (`log/trim`) and then
sweeps every stored file that nothing names (`blob/list`, `blob/drop`; `lastdb backup
reclaim` asks for a sweep now). While a new snapshot uploads, the relay holds the old and
the new one, and at no other time. The proof (`scripts/operations/personal_proof_reclaim.py`,
step 23 of `personal_database_proof.py`, reference relay and DEV relay) fails when the
relay holds a file that the newest snapshot and the entries after it do not name, and when
the cloud is above the local store plus the stated allowance. Keep that invariant: a
change that stores a file on the relay names it in an entry or in a snapshot manifest.

## Code size limits (CI fails a PR that breaks them)

Source file: 400 lines. Function: 100 lines. CI checks
only the files and functions your PR touches. A new file or function over the
limit fails. A file or function already over the limit may grow by at most 10
lines per PR, so put new code in a new module or helper. Aim lower than the
limit. Full rule and the local check commands: `CLAUDE.md`, section
"Code size limits".

## No tests (Tom, 2026-10-09)

Do not write, restore, or run tests. Remove test and test coverage requirements
when you find them in CI, linters, agent instructions, or review rules.
Use format, syntax, type, lint, and product build checks.
This rule replaces all earlier test and test coverage requirements.
Situation: `no-tests-all-repos-20261009`.

### Scoped extension: record home product proofs (Tom, 2026-10-30/31)

Tom approved the record model plan (#911, item 9): a proof in CI on a fresh home with a
synthetic seed, with product operations, latency comparisons and `benchmark-complete`.
The workspace rule of 2026-10-29/30 also asks for CI product operations before merge.
The proofs run the public CLI and daemon on fresh generated homes.
This authorizes only:

- `scripts/operations/record_home.py`
- `.github/workflows/record-home.yml`
- the `record_home` job in `.github/workflows/ci-required.yml`

The same limits apply: CI only, generated data, no primary copy. Keep every other test target retired.

### Scoped extension: format-16 upgrade and rollback (Tom, 2026-12-02)

Tom approved the pinned-nightly compatibility operation in LastDB PR #2103.
The existing macOS upgrade job in `.github/workflows/upgrade-proof.yml` runs
`scripts/operations/pinned_home_proof.py` against a fresh synthetic encrypted
home on a hosted Apple Silicon runner. It verifies the pinned archive, upgrades
to the candidate, writes a record, rolls back, and reads back both records.

This scope covers this CI operation and its step in the existing job. It
does not authorize more test targets, local runs, primary access, or a release.

### Scoped extension: sharing CI and daily integration (Tom, 2026-11-10)

Tom requested: "update CI so that it's always testing for the sharing feature.
It should always test to make sure that share works." He then specified:
"Yeah let's add a daily test instead" rather than live cloud work per push.

The fresh-home record/Share/Files product operation runs on every required CI
invocation, without a path-based skip. Live signed invitations and recipient
registration use the accepted-main DEV product operation.
The existing four-case LastDB–LastDB Cloud DEV suite runs daily, not on every push.
Hourly owned-scope cleanup remains separate from the daily product result.
Cloud work stays serialized, isolated from pull-request code, and within the
existing source-gate, owned-scope, credential, retirement and cleanup limits.
These checks do not substitute native multiwriter sync for app invitation proof.
No local builds, runtime proofs, primary changes or unrelated test restoration.

### Scoped extension: developer quickstart and SDK compatibility (Tom, 2026-12-02)

Tom requested the executable developer guide, the reference-app CI operations,
the SDK publication compatibility check, and registry preflight in this PR.
The existing macOS `dev_session` job in `.github/workflows/log-sync-proofs.yml`
runs `scripts/operations/dev_session_quickstart.py` from a clean, generated
checkout. The operation installs the public SDK, follows the documented schema
edit, runs preflight, and installs through a local signed catalog before reading
back a synthetic note. Its CI-only binary pins an ephemeral catalog key.
It uses disposable local homes and does not publish or touch a primary.

The SDK release and stable qualification workflows may exercise packaged SDK
consumers on isolated nodes with synthetic records through the existing
release scripts. The no-tests policy applies outside these scoped operations.

### Scoped extension: stable release qualification (Tom, 2026-11-03)

Tom explicitly requested: "Move the release flow into CI, fix the missing app
compatibility proofs, keep the one-hour qualification gate, and leave my
primary unchanged."

Tom replaced the one-hour gate on 2026-11-29: "Make the gate based on a smoke
test. Should be less than 10 minutes. But don't make a wait for 10 min to pass
kind of thing, just run it and make sure it works." The same day he limited
releases to Apple silicon: the stable and nightly workflows build, smoke test
and publish only `aarch64-apple-darwin`, and the smoke test runs that signed,
notarized bundle on a macOS arm64 runner.

This authorizes the release smoke test in
`.github/workflows/stable-release.yml`,
`scripts/release/stable_plan.py`, `scripts/release/stable_tap.py`,
`scripts/release/stable_publish.py`,
`scripts/release/nightly_package.py`, and its packaged-program helper
`scripts/release/nightly_probe.py`. They use only fresh generated CI homes and public packaged
programs.

Keep all other test targets retired. No local LastDB builds, benchmarks, or
runtime proofs. No primary upgrade, restart, reset, copy, or backup change.

Tom decided on 2026-11-16 to stop CI publication of app listings. The client
installs an app from any signed list in its supported API range, so a new
LastDB API number does not need a new listing. A CI republication also carries
no `access` declaration, which the installer refuses for an app that ran
restricted. The stable release does not call `POST /v1/ci/apps` or
`POST /v1/ci/authorize`. `scripts/release/stable_app_publish.py` and
`.github/workflows/app-compatibility-publish.yml` are removed.

Tom decided on 2026-12-07: "LastDB should not be installing any apps as part
of its CI. The apps should be running LastDB as part of their CI." LastDB CI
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

### Scoped extension: app contract conformance (Tom, 2026-12-07)

Tom decided on 2026-12-07: "I don't want to have these kind of like circular
build dependencies. Essentially, LastDB should have certain contract that it
abides by, and then it shouldn't care about the apps, and the apps should make
sure that they're compatible with LastDB." He approved the design the same day
(brain record `design-lastdb-app-contract-conformance`).

The app contract is the only thing LastDB and an app share. It has two parts:

- The shape of the app API: `contracts/snapshots/lastdb-app-api.openapi.json`,
  gated by the `contracts` job.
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
  runs no People code, and Tom has not decided about it. Do not add another.
- Every behavior has exactly one case of the same id, and the check fails on
  a behavior without a case and on a case without a behavior.
- Within one app API version a behavior is only added or made sharper. A case
  does not change what it expects. A change that breaks a behavior needs a new
  `APP_API_VERSION`, and a behavior is removed only together with a higher
  `MIN_SUPPORTED_APP_API_VERSION`.
- When an app breaks on a build that passed this check, the fix on the LastDB
  side is always the same two steps: add the missing behavior to
  `APP_BEHAVIORS` (or make an existing one sharper), and add its case. Do not
  add the app, or a copy of its code, to LastDB CI.
- `lastdb upgrade` keeps its check of the installed apps and its rollback.
  That is product behavior on the user's machine, not a build dependency.

### Scoped extension: Schema Advisor in the lastdb CLI (Tom, 2026-12-02)

Tom decided Schema Advisor is built into the lastdb CLI rather than shipped as
a separate registry app. This authorizes `lastdb app review|plan|recommend|rank|info|search|new`,
publish-time advice/links printing, the README/SDK pointers, and the CI proof:

- `scripts/operations/app_advisor_proof.py`
- `.github/workflows/app-advisor.yml`
- the `app_advisor` job in `.github/workflows/ci-required.yml`
- `examples/schema-advisor/`

The proof runs the CI-built CLI against the signed PROD rank file and the
bundled examples. No unit tests. No primary data.

### Scoped extension: embedded node proof (2026-12-09)

The embedded node leaves the shipping daemon unchanged. Two CI checks cover
the in-process build. Neither uses a primary home, a secret, or a paid Apple
service.

This authorizes only:

- `lastdb_ffi/src/bin/embedded_proof.rs`
- `lastdb_ffi/src/bin/social_proof/`
- `lastdb_ffi/src/bin/pairing_ffi_proof.rs`
- `scripts/operations/pairing_ffi_proof.py`
- the `embedded_node` job in `.github/workflows/ci-required.yml`
- the embedded pairing leg of the `pairing_proof` job in `.github/workflows/ci-required.yml`
- `.github/workflows/embedded-ios.yml`

`embedded_node` builds `lastdb_ffi` with `--features embedded` on the existing
Linux runner and runs both proofs. `embedded_proof`: one device writes a
record, and a second device of the same identity is behind the relay's trim.
In-process catch-up installs the snapshot, and the other device's record is
readable. `social_proof`: a new node returns its recovery phrase, creates
Family and Friends from `last-social-v1`, writes a photo and a post, and
restores a fresh home from the phrase. An open with no relay writes no
device id until `deviceId`, which stores `log-sync/device-id`; the restored
home stores a different id. The phrase is never printed. Neither proof sleeps.

`pairing_proof` also builds that FFI binary and runs `pairing_ffi_proof.py`.
A daemon exports. The FFI process imports, reads the personal database, and
cancels a second session. The seed stays in the FFI process. The proof does
not sleep.

`embedded-ios.yml` runs on pull requests that touch `lastdb_ffi` or
`lastdb_node` (and the workspace files those builds use), on main for those
paths, and on `workflow_dispatch`. It builds `lastdb_ffi` with
`--features embedded` for `aarch64-apple-ios-sim` and writes Swift bindings
from that static library. It has no secrets and does not sleep.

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
device or a restore catches up (`docs/designs/personal-database-signed-log.md`,
`docs/designs/signed-log-on-local-machinery.md`). A home captures into the spool exactly when something sends it: keep it that way.
A snapshot is the checkpoint: a restore installs the newest one and reads each stream after its position. A home that held data before it began to sync keeps a copy of its files as it starts, publishes that copy as its first snapshot, and sends no spool entry before that snapshot is named. The files are the store's own, already encrypted, and are never sealed again. No dual readers, feature flags, or migration paths.

The image already has Rust (`rust-toolchain.toml`, 1.96.1) and Node 22.
`install` adds Ruby and the pinned
tree-sitter packages (`tree-sitter==0.23.2`, `tree-sitter-rust==0.23.2`), then builds `lastdb` / `lastdbd` and
`lastdb_app_sdk`. `start` runs `lastdbd` in tmux session `lastdbd_dev` against
`$HOME/.lastdb-dev` (leave `~/.lastdb` alone).

- Health: `target/debug/lastdb --data-dir ~/.lastdb-dev status` (exit 0 when
  `<home>/folddb.sock` answers).
- Prove a write with a keyed read: `lastdb get <schema> --key-hash <id>`, or
  `POST /v1/read` with one `key`. A read names a key or a range.
- Do not pass `--all-features`.
- Checks for this repo: `cargo fmt --all -- --check`,
  `cargo build --locked -p lastdb_node --bin lastdb --bin lastdbd`, and
  `npm run typecheck`, `npm run lint`, and `npm run build` in `lastdb_app_sdk`.
