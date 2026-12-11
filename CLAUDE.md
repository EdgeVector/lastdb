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

# CLAUDE.md — EdgeVector/lastdb monorepo

For work on sharing, follow
[Signed log and sharing (cloud API v3)](AGENTS.md#signed-log-and-sharing-cloud-api-v3).

## Owned values and alternate keys

Use one schema with fields marked as alternate keys for the same records. A schema names no key.
Canonical field reuse supplies definitions and types. It does not share record values.
The alternate key rules are in brain `concepts-lastdb-canonical-model`.
Older data moves by a copy into a fresh home. Source work does not authorize a primary data change.

## Builds and benchmarks run in CI (Tom, 2026-10-23)

This rule supersedes the local build commands and coordination rules below.

This rule applies to agents on the maintainer's machine. Outside contributors can build and run
Clippy locally, as [CONTRIBUTING.md](CONTRIBUTING.md) describes.

- Do not run benchmarks on local developer machines.
- Do not run local builds, `cargo check`, or `cargo clippy` for LastDB.
- Make the code changes, then open or update the PR. Use GitHub Actions for builds and benchmarks.
- Do not acquire or wait for the host build or measurement lock.
- Stop and clean up a local benchmark that you own. Do not stop another agent's process.
- Tell your subagents about this rule. Review the PR results before merge.
- Lightweight source, syntax, and format checks can run locally. Tests remain retired.
- Product PRs require `benchmark-complete`: valid measurements and verified artifact uploads.
- Documentation-only PRs skip measurements. Main pushes and nightly runs keep their benchmark recipes.
- Slowdowns are advisory. Build failures, incomplete measurements, and failed uploads block the completion check.
- Any settled database checkpoint above 1.5× the total record bytes (report field `stored_record_bytes`) blocks `benchmark-complete` and merge after one size pass. Search stays off. Deletes use the remaining record data.
- While CI waits, do not substitute a local build or benchmark.

## Keep load testing off AWS (Tom, 2026-12-02)

Never use AWS or DynamoDB for load, stress, scale, or throughput testing.
Use synthetic data and the in-repo reference relay on a GitHub-hosted runner.
Keep deployed cloud checks small and functional. The LastDB log-sync workflow
uses the reference relay on PRs and pushes to main. The daily cloud recovery
workflow enables live DEV checks on accepted main.

### Reference relay ceiling

`reference_relay` (`reference_relay/README.md`) is strictly a single-process,
local-filesystem harness for `lastdb dev` and isolated CI proofs. Never add
multi-tenant auth, billing/eligibility, durable cloud object-store backends
(S3/R2), horizontal scaling, or fleet GC to `reference_relay`—those belong
exclusively in private `EdgeVector/lastdb-infra`. `scripts/lints/source_lints.py`
(`_check_reference_relay_ceiling`) enforces its `Cargo.toml` dependency
allowlist (`REFERENCE_RELAY_ALLOWED_DEPS`) and scans `reference_relay/src/` for
cloud/AWS markers.

> **READ FIRST BEFORE DESIGNING OR PLANNING — LastDB is Dynamo-style NoSQL,
> NOT a table/SQL database.** There is no WHERE-style field filter and no
> JOIN. Records are reached by a named key.
>
> | Operation | Shape | Complexity |
> |---|---|---|
> | Point get | exact hash (or hash+range) key | **O(1)** |
> | Range under one hash | prefix/between on the range key, hash fixed | **O(log M)** |
> | Multi-get | K exact keys | **O(K)** |
> | Key listing | `keys_only` with no key and no range; pages of primary keys | **grows with the schema** |
> | Field-value filter | — | **not supported** |
>
> Storage ladder: **schema → record → file**. A schema is a catalog, not
> a table. Each primary key holds one record: all fields of the schema in one
> stored value, with one stamp and revision for the complete record. A record can own one file,
> stored at a path made from its schema and key. A field marked as an alternate key finds the same record: LastDB computes
> the entry from the record's fields, and a write sends no key value. A replacement supplies the
> complete payload without merging. A relationship with different data uses its own schema.
>
> The key listing is the one whole-schema read (Tom, 2026-11-17; `docs/app-api.md`, Read). It returns
> keys, not records. List the keys, then read the records by key in batches. Use it to build, rebuild or
> inspect, not as the normal read path.
>
> **Read before you design** (the brain records are canonical; if a code
> comment disagrees with them, they win; fix the comment):
> `brain get concepts-lastdb-canonical-model` ·
> `brain get concepts-lastdb-agent-access-model` (the complexity table above
> is also in the canonical model)

One cargo workspace: `fold_db/crates/{core,model,observability}` (core engine,
pure domain model, and telemetry), `schema_service/crates/{schema_types,core}`
(shared wire types and offline advice vocabulary for schema-advisor),
`lastdb_node` (the `lastdb`/`lastdbd` Mini daemon — the shipped product,
including the `host`, `lastdb_uds`, `profile`, `personal_identity`,
`author_identity`, and `device_identity` modules), plus shared `app_identity_crypto`,
`cloud_backup_protocol`, `mutation_log`, and `vendor/laststore`. (The `fold_db_node`
desktop node, Tauri app, and `file_to_markdown` were deleted in the Mini-only
cutover 2026-07-12; restore point: branch `archive/desktop-dmg-pre-removal`.)

## CI checks

The sharing checks use the fresh-home Share/Files product operation and the
accepted-main DEV integration. The required gate (`ci-required`) runs fmt, clippy, lints, a
tracked-text secret scan (`EdgeVector/.github/secret-scan` pinned by SHA), builds and the
mandatory record/Share operation.

Open or update a PR after the source changes. Read the required checks and
the `LastDB benchmarks` summary in GitHub. Product changes require completed
benchmarks and verified artifact uploads. Link the CI run in the PR; do not
commit a duplicate report or receipt. Fix failures through source commits.
Do not substitute a local build or benchmark while CI waits.

Each benchmark suite compares the exact base and candidate commits on one
GitHub machine. Disk/delete checks run independently from speed benchmarks.
Read `scripts/benchmarks/README.md` for the standard and nightly recipes,
artifact contents, and measurement limits. Slowdowns remain advisory.

Format checks can run locally with `cargo fmt --all -- --check`.
Use `cargo fmt --all` to format source changes before a commit.

The commands below are CI audit commands. Do not run build or clippy commands
on local developer machines.

The required PR gate (`.github/workflows/ci-required.yml`) runs the source
lints on every PR and main push, discovering workspace crates from `Cargo.toml`:

```bash
python3 scripts/lints/source_lints.py
```

PR / merge: this repo is canonical on GitHub since 2026-09-29 (brain
`decision-2026-09-29-fold-venue-back-to-github`). Open PRs with
`gh pr create -R EdgeVector/lastdb --head <branch>` and merge with
`gh pr merge <n> -R EdgeVector/lastdb --auto --squash`. The required checks are
`ci-required`, `generated-evidence`, `benchmark-complete`, and `log-sync-proofs-complete`.

After you publish or update a PR, read its comments, reviews, and CI results.
Fix the required changes and check again. Continue until the PR merges or closes.
Do not end the work at publication or at green CI with unresolved review comments.

## Code size limits (CI-enforced on the lines you change)

Write Rust so that small, focused files and functions are the default. CI job
`diff_file_size` (`.github/workflows/ci-required.yml`) fails a PR that breaks
these limits. It checks only the files and functions the PR touches. Old code
is not checked until you touch it.

| What | Limit |
|---|---|
| Source file | 400 lines |
| Function | 100 lines |

- A **new** file or function over the limit fails.
- A file or function that **crosses** the limit (was under, now over) fails.
- A file or function that is **already over** may grow by at most 10 lines per
  PR, and may always shrink. Prefer to split it: move the new code into a new
  module or helper function.
- Aim lower than the limit. A function of about 30 lines and a file of about
  200 lines read well.
- Override only for generated code or a data table: put
  `lint:file-size-ok <reason>` (file) or `lint:fn-size-ok <reason>` (function)
  in the code. Do not use an override to avoid a split.
- A split must not trade one kind of debt for another. Do not add
  `#[allow(clippy::too_many_arguments)]` (or any other new `#[allow]`) to make
  extracted helpers compile. Group the values the helpers share into a small
  context struct and pass that, or pick a split point with fewer inputs. The
  workspace already carries dozens of these allows from earlier splits; do not
  add to them, and remove the ones in code you touch.
- CI job `diff_file_size` runs the SHA-pinned `EdgeVector/.github/source-diff-policy`
  action on `.rs`, `.py`, and `.ts` files: newly added or newly crossed files stay `<= 400`
  lines, touched Rust functions stay `<= 100` lines, and a PR may not add more
  `too_many_arguments` allows than it removes (override one line with
  `lint:allow-ok <reason>`).
- Brain: `preference-fold-code-size-limits`.

## Current memory and disk boundary

Normal startup and direct constructors use disk format v2 storage (`laststore::disk_run`).
`CoreWarmSet` holds the used records (one decoded record for each record key) and the typed definitions.
The private native queue retains prepared disk bytes until flush. Ordinary
reads cannot use that queue. Native requests complete a durable run commit and
their clean core memory publication before the ack. No collection timer delays them.

- `fold_db/crates/core/src/resident.rs` holds the core model, memory charges,
  the warm-set byte limit, and shared counters. Read its module doc before
  a change.
- `ResidentGraph`, `LogicalResidentSet`, and `NativeWriteGraph` are removed.
  No storage opt-in or `LASTDB_RESIDENT_MODE` choice selects the serving path.
- Empty homes initialize in the current format: `HOME_FORMAT`, `RECORD_NODE_BYTES` and `RECORD_PROFILE` in
  `fold_db/crates/core/src/storage/format.rs` (scripts read `scripts/harness.py`).
  This program opens only that format. A format change copies records from the old home into a fresh home.
  Startup refuses a stored schema that does not own its values. Startup does not convert data.
- Dead-code passes use a compiler cascade and a zero-reference scan. Nothing
  else counts as proof.

## Ask the brain for anything project-specific

CLAUDE.md holds commands only. For architecture, security model, build and CI
caveats, current gates/approvals, and gotchas, ask the brain
(`brain ask "<q>"` / `brain get <slug>`):

- `concepts-fold-build-test-ci-safety` — fmt gate, non-test lints (incl. byte-slice ban), workspace path-dep model, downstream submodule pointer policy.
- `concepts-fold-dev-run-and-app-isolation` — dev-node flags, app-isolation opt-out, socket-only-default vs `--with-tcp`, keyless dev, log volume knobs, Lambda/CDK.
- `concepts-fold-error-handling-idioms` — `From<SourceError>` + bare `?`; error types; coding standards.
- `concepts-fold-endpoint-registry` — `lastdb_node/environments.json` for prod (`lastdb_node::profile` via `lastdb_node/build.rs`) plus runtime DEV config (`LASTDB_DEV_ENVIRONMENTS_JSON`, `LASTDB_DEV_ENVIRONMENTS_FILE`, or `~/.config/lastdb/dev-environments.json`), no-hardcoded-urls lint.
- `concepts-fold-trust-boundary-loopback` — loopback owner-context invariant + target trust model + door-2 release gate.
- `concepts-fold-db-node-internals` — fold_db core architecture, storage, schema system, feature flags, AI provider config.
- `concepts-fold-schema-service` — historical note; Schema Service HTTP is removed (advice vocabulary remains for schema-advisor).
- `concepts-observability-conventions` — tracing/redaction/spawn/egress rules.
- `concepts-edgevector-repo-layout`, `projects-monorepo-consolidation` — layout + migration history.
- `concepts-claude-shell-gotchas-edgevector` — zsh glob / sandboxed PATH.
- Size limits (`contracts/disk_format/src/versions.rs`, `contracts/lastdb_api/src/limits.rs`, `fold_db/crates/model/src/record_value.rs`, `fold_db/crates/model/src/keys.rs`). A local write has the 64 KiB record cap (`MAX_RECORD_BYTES`). A growing list is one record per entry in a HashRange schema; large bytes go in a file blob.

The docs folders were removed on 2026-11-02 (Tom). `docs/app-api.md` is the
app API contract. `docs/home-format.md` describes the format 16 home on disk as
built: the files, the rows, and what travels in a snapshot. Update it in the
same PR as a change to the home. `docs/designs/` keeps designs for work in progress. Read a
removed page with `git show 13a2cf188:<path>`.

Unshipped protocol drafts, spikes, and pre-activation cloud designs stay in Brain or private
`EdgeVector/lastdb-infra`. Wire contracts and design docs enter public `EdgeVector/lastdb`
only when approved for `lastdb_node` implementation.
