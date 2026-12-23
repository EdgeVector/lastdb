# CLAUDE.md — EdgeVector/lastdb monorepo

Instructions for coding agents (Claude, Codex, Cursor or any other) working in
this repository. Changes come from the maintainers; people who want one open
an issue, as the
[EdgeVector contributing guide](https://github.com/EdgeVector/.github/blob/main/CONTRIBUTING.md)
describes.

For work on sharing, follow
[Signed log and sharing (cloud API v3)](AGENTS.md#signed-log-and-sharing-cloud-api-v3).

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
> The key listing is the one whole-schema read (`docs/app-api.md`, Read). It returns
> keys, not records. List the keys, then read the records by key in batches. Use it to build, rebuild or
> inspect, not as the normal read path.
>
> The app API contract is the `lastdb_api` crate (`contracts/lastdb_api/src`), generated as
> `contracts/snapshots/lastdb-app-api.openapi.json` and explained in [docs/app-api.md](docs/app-api.md).
> If a code comment disagrees with them, they win; fix the comment.

## Owned values and alternate keys

Use one schema with fields marked as alternate keys for the same records. A schema names no key.
Canonical field reuse supplies definitions and types. It does not share record values.
Older data moves by a copy into a fresh home, never by an in-place conversion.

## Workspace

One cargo workspace: `fold_db/crates/{core,model,observability}` (core engine,
pure domain model, and telemetry), `schema_service/crates/{schema_types,core}`
(shared wire types and offline advice vocabulary for the schema advisor),
`lastdb_node` (the `lastdb`/`lastdbd` Mini daemon — the shipped product,
including the `host`, `lastdb_uds`, `profile`, `personal_identity`,
`author_identity`, and `device_identity` modules), plus shared `app_identity_crypto`,
`mutation_log`, and `vendor/laststore`. (The `fold_db_node`
desktop node, Tauri app, and `file_to_markdown` were deleted in the Mini-only
cutover 2026-07-12; restore point: branch `archive/desktop-dmg-pre-removal`.)

Several crate names, paths and environment variables still say `fold_db`,
`folddb` or `FOLDDB_*`. Keep those literal names; write "LastDB" in user-facing text.

## Build and check

Format before a commit:

```bash
cargo fmt --all
cargo fmt --all -- --check
python3 scripts/lints/source_lints.py
```

You can build and run Clippy locally (see [CONTRIBUTING.md](CONTRIBUTING.md)).
Run a node only on a throwaway `LASTDB_HOME`; never point a development build
at a real `~/.lastdb`.

- Do not run benchmarks locally. Benchmarks run in GitHub Actions on the PR.
- Do not add tests. Use format, syntax, type, lint and build checks, and the
  CI product operations described in [AGENTS.md](AGENTS.md#no-tests).
- Do not commit raw logs, samples, request/reply dumps, generated receipts, or
  build artifacts. The CI summary and artifacts are the validation record; link
  the run in the PR. Keep secrets out of all output. The required
  `generated-evidence` check enforces this
  ([policy](https://github.com/EdgeVector/.github/tree/main/generated-evidence)).
- Public text here does not name people, private records, or particular
  machines or installs; state the rule itself. The `generated-evidence`
  check fails on them (rule `internal-process-note`).

## CI checks

The required gate (`ci-required`, `.github/workflows/ci-required.yml`) runs fmt,
clippy, the source lints, a tracked-text secret scan, builds and the mandatory
fresh-home record/Share/Files product operation. The source lints discover
workspace crates from `Cargo.toml`. The required checks for a merge are
`ci-required`, `generated-evidence`, and `benchmark-complete`.
`log-sync-proofs-complete` is not a merge gate since 2026-12-14 (clean-slate
protocol); it gates the nightly and the stable release.

Benchmarks:

- Product PRs require `benchmark-complete`: valid measurements and verified artifact uploads.
- Documentation-only PRs skip measurements. Main pushes and nightly runs keep their benchmark recipes.
- Slowdowns are advisory. Build failures, incomplete measurements, and failed uploads block the completion check.
- Any settled database checkpoint above 1.5× the total record bytes (report field
  `stored_record_bytes`) blocks `benchmark-complete` and merge after one size pass.
- Each suite compares the exact base and candidate commits on one GitHub machine.
  Disk/delete checks run independently from speed benchmarks. Read
  `scripts/benchmarks/README.md` for the standard and nightly recipes, artifact
  contents, and measurement limits.

Open PRs against `main` on GitHub. Fix failures through source commits. After
you publish or update a PR, read its comments, reviews, and CI results, fix what
is required, and check again until the PR merges or closes.

## Keep load testing off AWS

Never use AWS or DynamoDB for load, stress, scale, or throughput testing.
Use synthetic data and the in-repo reference relay on a GitHub-hosted runner.
Keep deployed cloud checks small and functional. The log-sync workflow
uses the reference relay on PRs and pushes to main. The daily cloud recovery
workflow runs live DEV checks on accepted main.

### Reference relay ceiling

`reference_relay` (`reference_relay/README.md`) is strictly a single-process,
local-filesystem harness for `lastdb dev` and isolated CI proofs. Never add
multi-tenant auth, billing/eligibility, durable cloud object-store backends
(S3/R2), horizontal scaling, or fleet GC to `reference_relay`. Those belong to
the hosted LastDB Cloud service, which is not in this repository.
`scripts/lints/source_lints.py` (`_check_reference_relay_ceiling`) enforces its
`Cargo.toml` dependency allowlist (`REFERENCE_RELAY_ALLOWED_DEPS`) and scans
`reference_relay/src/` for cloud/AWS markers.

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
  context struct and pass that, or pick a split point with fewer inputs.
- CI job `diff_file_size` runs the SHA-pinned `EdgeVector/.github/source-diff-policy`
  action on `.rs`, `.py`, and `.ts` files: newly added or newly crossed files stay `<= 400`
  lines, touched Rust functions stay `<= 100` lines, and a PR may not add more
  `too_many_arguments` allows than it removes (override one line with
  `lint:allow-ok <reason>`).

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
  The home marker states a writer format and a minimum reader format (`HOME_MIN_READER`); this program
  opens a home whose minimum reader format is at most its `HOME_FORMAT`. A stored addition raises only
  `HOME_FORMAT`. A change an older build would misread raises `HOME_MIN_READER` (with a declared reason)
  and means a copy of the records from the old home into a fresh home.
  Startup refuses a stored schema that does not own its values. Startup does not convert data.
- Dead-code passes use a compiler cascade and a zero-reference scan. Nothing
  else counts as proof.

## Where things are

- **Endpoints.** `lastdb_node/environments.json` holds the prod endpoints
  (`lastdb_node::profile` via `lastdb_node/build.rs`). DEV endpoints are runtime
  config only (`LASTDB_DEV_ENVIRONMENTS_JSON`, `LASTDB_DEV_ENVIRONMENTS_FILE`, or
  `~/.config/lastdb/dev-environments.json`). The source lints reject hardcoded URLs.
- **Errors.** Implement `From<SourceError>` for the error type and use a bare `?`.
- **Logging.** Structured `tracing` fields, `redact!()` for sensitive values,
  instrumented `tokio::spawn`, and a propagation comment on every outbound
  `reqwest` client: [README.md](README.md#observability-conventions).
- **Size limits.** `contracts/disk_format/src/versions.rs`,
  `contracts/lastdb_api/src/limits.rs`, `fold_db/crates/model/src/record_value.rs`,
  `fold_db/crates/model/src/keys.rs`. A local write has the 64 KiB record cap
  (`MAX_RECORD_BYTES`). A growing list is one record per entry in a HashRange
  schema; large bytes go in a file blob.
- **Docs.** `docs/app-api.md` explains the app API contract (`contracts/lastdb_api`). `docs/home-format.md`
  describes the current home on disk as built: the files, the rows, and what
  travels in a snapshot. Update it in the same PR as a change to the home.
  `docs/designs/` keeps designs for work in progress. Read a removed page with
  `git show 13a2cf188:<path>`.

Unshipped protocol drafts, spikes, and pre-activation cloud designs stay out of
this public repository. Wire contracts and design docs enter it only when
approved for `lastdb_node` implementation.
