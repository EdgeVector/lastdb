# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here; generated machine-readable snapshots
live under `contracts/snapshots/` and are checked in CI by the unified `contracts` job
(`scripts/ci/check_contracts.py` in `.github/workflows/ci-required.yml`).

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification.

## Structure

| Path | Contract | Generated Snapshot(s) | Change Policy |
|---|---|---|---|
| `contracts/disk_format/` | LastDB format-16 disk versions, all 6 `vendor/laststore` binary formats, 19 HKDF/HMAC/AAD crypto domains & hash tags, home directory layout, single canonical snapshot file whitelist, physical collections, KV prefixes, key escaping, and versioned on-disk JSON DTO schemas (`dto_ops`, `dto_sync`, `dto_home`, `dto_store`) | `contracts/snapshots/disk-format.manifest.json` | Breaking-change gated (`scripts/ci/disk_format_breaking.py`, including JSON Schema diffing under `schemas.*`; intentional break requires label `disk-format-break-approved`) |
| `contracts/lastdb_api/` | LastDB Unix-socket API versions, capabilities, extensions, limits, Tier 1 App API (`/v1/*`, `/v1/x/*`), Tier 2 Owner Socket API (`/health`, `/api/*`, `/api/databases/{database}/*`), and CLI JSON outputs | `contracts/snapshots/lastdb-app-api.openapi.json`, `contracts/snapshots/lastdb-owner-api.openapi.json`, `contracts/snapshots/lastdb-api-surface.json` | Tier 1 App API is additions-only (`oasdiff`; intentional break requires label `lastdb-app-api-break-approved`); Tier 2 Owner API is snapshot-checked with tracked diff + `API_VERSION` bump; TS (`app_api_types.py`) and Rust (`app_client_types.py`) SDK bindings are checked in CI |
| `contracts/relay_protocol/` | Exemem Relay v1 HTTP routes, headers, bodies, errors, revision/feature negotiation, and trim/drop rules | `contracts/snapshots/exemem-relay.openapi.json` | Additions-only under `/relay/v1/` (`oasdiff` + `REVISION` bump; intentional schema-tightening/break requires label `relay-contract-break-approved`) |
| `contracts/mutation_log/` | Signed log entry wire format (`SignedEntry`, 9 kinds), binary signing layout, `AcceptEntry`, and grant book | Embedded into `contracts/snapshots/exemem-relay.openapi.json` via feature `schema` | Governed by the same relay contract gate |
| `contracts/exemem_cloud_api/` | Non-relay Exemem cloud HTTP API: device self-registration, billing/payments, developer API keys, app registry publication/inspection/withdrawal, and signed static index, rank, and node release documents | `contracts/snapshots/exemem-cloud.openapi.json` | Snapshot-checked against crate output with tracked `oasdiff changelog` against base |

## CI Gate & Ownership

- **Unified CI job (`contracts`)**: regenerates all 5 crate-backed snapshots into `$RUNNER_TEMP/contracts/`, uploads them as artifact `contracts-snapshots-<run_id>`, verifies byte-for-byte equality with `contracts/snapshots/`, enforces breaking-change rules, and writes a PR summary table to `$GITHUB_STEP_SUMMARY`.
- **Ownership (`.github/CODEOWNERS`)**: changes under `/contracts/` automatically request maintainer review.

## Purity Rules

Every library crate under `contracts/` is checked by `scripts/lints/source_lints.py`:
- No filesystem, network, process, thread, clock, environment, or randomness calls.
- No global mutable/lazy statics.
- JSON Schema generation (`schemars`) stays behind an optional `schema` feature so runtime consumers carry minimal dependencies.

## Downstream Submodule Note (`EdgeVector/exemem-infra`)

`EdgeVector/exemem-infra` consumes `relay_protocol` and `mutation_log` through its `fold/`
submodule. Crate names are unchanged (`relay_protocol`, `mutation_log`); on the next `fold`
submodule bump in `exemem-infra`, update its `Cargo.toml` paths from:
- `fold/relay_protocol` → `fold/contracts/relay_protocol`
- `fold/mutation_log` → `fold/contracts/mutation_log`
