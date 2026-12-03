# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here; generated machine-readable snapshots
live under `contracts/snapshots/` and are checked in CI by the unified `contracts` job
(`scripts/ci/check_contracts.py` in `.github/workflows/ci-required.yml`).

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification.

## Structure & Breaking-Change Policy

| Path | Contract | Generated Snapshot(s) | Compatibility Mode & Gate | Break-Glass Label |
|---|---|---|---|---|
| `contracts/lastdb_api/` | LastDB Unix-socket API: versions, capabilities, extensions, limits, Tier 1 App API (`/v1/*`, `/v1/x/*`), and Tier 2 Owner Socket API (`/health`, `/api/*`, `/api/databases/{database}/*`) | `lastdb-app-api.openapi.json`, `lastdb-owner-api.openapi.json`, `lastdb-api-surface.json` | **Tier 1 (GA):** backward-compatible, additions-only (`oasdiff breaking` + `installed_app_gate`). **Tier 2 (skew-window):** blocking `oasdiff breaking` + `API_VERSION` / `MIN_SUPPORTED_API_VERSION`. TS (`app_api_types.py`) and Rust (`app_client_types.py`) SDK bindings are checked in CI. | `lastdb-app-api-break-approved` (Tier 1), `lastdb-owner-api-break-approved` (Tier 2) |
| `contracts/relay_protocol/` | Exemem Relay v1 HTTP routes, headers, bodies, errors, `SnapshotManifest`, revision/feature negotiation, and trim/drop rules | `exemem-relay.openapi.json` | **Full (negotiated):** additions-only under `/relay/v1/` (`oasdiff breaking` + semantic `REVISION` bump, ignoring doc-only edits). | `relay-contract-break-approved` |
| `contracts/mutation_log/` | Signed log entry wire format (`SignedEntry`, 9 kinds), binary signing layout, `AcceptEntry`, and grant book | Embedded into `exemem-relay.openapi.json` via feature `schema` | Governed by the same relay contract gate. | `relay-contract-break-approved` |
| `contracts/exemem_cloud_api/` | Non-relay Exemem cloud HTTP API: device self-registration, billing/payments, developer API keys, app registry publish/inspect/withdraw, and signed static list, rank, and node release documents | `exemem-cloud.openapi.json` | **Backward (deployed CLI skew):** blocking `oasdiff breaking` + tracked changelog (use expand-and-contract on Exemem before retiring fields). | `exemem-cloud-api-break-approved` |
| `contracts/disk_format/` | LastDB format-16 disk versions, all 6 `vendor/laststore` binary formats, 42 HKDF/HMAC/AAD crypto domains & hash tags, home directory layout, single canonical snapshot whitelist, physical collections, KV prefixes, key escaping, and versioned on-disk JSON DTO schemas | `disk-format.manifest.json` | **Full within Format 16 (upgrade + rollback):** blocking constant/list/schema diff (`disk_format_breaking.py`, including `format`, `required_files`/`retired_prefixes`, and rollback hazards on `deny_unknown_fields`). | `disk-format-break-approved` |

## Interface Evolution Rules

1. **Zero shadow types:** runtime crates serialize/deserialize the structs and constants defined here directly.
2. **Expand-and-contract:** add new fields/routes alongside old ones, adopt across the compatibility floor (`MIN_SUPPORTED_*` / pinned nightly), mark deprecated, and retire into permanent `retired_*` tombstones.
3. **Break-glass workflow:** applying a `*-break-approved` label on a PR and re-running `contracts` queries PR labels live via GitHub API (no dummy commit needed); post-merge `main` pushes inherit the merged PR's labels so releases stay green.
4. **CLI `--json` scope:** `contracts/lastdb_api/` defines the Unix-socket HTTP API contract plus three explicitly modeled CLI `--json` shapes (`CliStatusJson`, `CliOpsJson`, `CliOpsSinceJson`), all three snapshotted and breaking-checked in `lastdb-owner-api.openapi.json`; other CLI `--json` outputs are outside the OpenAPI snapshots unless promoted.

## Synchronizing Snapshots & SDK Bindings

Use the single helper script to update all 6 snapshots and all generated TS/Rust SDK bindings in order:

```bash
# Preferred (no local Cargo build — downloads from CI run):
python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>

# Or locally when building Rust crates directly:
python3 scripts/ci/sync_contracts.py --local
```

## Purity Rules

Every library crate under `contracts/` (plus `app_identity_crypto` and `cloud_backup_protocol`) is checked by `scripts/lints/contracts_purity.py` (invoked by `source_lints.py`) and crate-local `clippy.toml` (`-F clippy::disallowed_methods -F clippy::disallowed_types`, plus `--features schema`, `app_identity_crypto` default vs `--features registry`, and `relay_protocol --features presigned` / `--features schema,presigned` Clippy in CI):
- Per-crate dependency allowlist (no `dev-dependencies`, `build-dependencies`, `build.rs`, or renamed runtime crates).
- No filesystem, network, process, thread, clock, environment, randomness, or global static calls.
- `schemars` (feature `schema`), `url` (feature `presigned` on `relay_protocol`), and `exemem_cloud_api`/`json-canon`/`node-semver`/`serde_json` (feature `registry` on `app_identity_crypto`) must stay `optional = true` and off in `[features].default`.

## Downstream Submodule Note (`EdgeVector/exemem-infra`)

`EdgeVector/exemem-infra` consumes `relay_protocol` and `mutation_log` through its `fold/`
submodule. Crate names are unchanged (`relay_protocol`, `mutation_log`); on the next `fold`
submodule bump in `exemem-infra`, update its `Cargo.toml` paths from:
- `fold/relay_protocol` → `fold/contracts/relay_protocol`
- `fold/mutation_log` → `fold/contracts/mutation_log`
