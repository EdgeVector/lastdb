# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here. Generated machine-readable snapshots
for the existing runtime contracts live under `contracts/snapshots/` and are checked in CI by
the unified `contracts` job (`scripts/ci/check_contracts.py` in
`.github/workflows/ci-required.yml`). The dormant bulletin and gossip v1 contracts have no
generated snapshots in their first contract-only stage, as described below.

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification.

## Structure & Breaking-Change Policy

| Path | Contract | Generated Snapshot(s) | Compatibility Mode & Gate | Break-Glass Label |
|---|---|---|---|---|
| `contracts/lastdb_api/` | LastDB Unix-socket API: versions, capabilities, extensions, limits, Tier 1 App API (`/v1/*`, `/v1/x/*`), and Tier 2 Owner Socket API (`/health`, `/api/*`, `/api/databases/{database}/*`) | `lastdb-app-api.openapi.json`, `lastdb-owner-api.openapi.json`, `lastdb-api-surface.json` | **Tier 1 (GA):** backward-compatible, additions-only (`oasdiff breaking` + `installed_app_gate`). **Tier 2 (skew-window):** blocking `oasdiff breaking` + `API_VERSION` / `MIN_SUPPORTED_API_VERSION`. TS (`app_api_types.py`) and Rust (`app_client_types.py`) SDK bindings are checked in CI. | `lastdb-app-api-break-approved` (Tier 1), `lastdb-owner-api-break-approved` (Tier 2) |
| `contracts/relay_protocol/` | Exemem Relay v1 HTTP routes, headers, bodies, errors, `SnapshotManifest`, revision/feature negotiation, and trim/drop rules | `exemem-relay.openapi.json` | **Full (negotiated):** additions-only under `/relay/v1/` (`oasdiff breaking` + semantic `REVISION` bump, ignoring doc-only edits). | `relay-contract-break-approved` |
| `contracts/bulletin_protocol/` | Dormant generic encrypted discovery bulletin board: app actors, scoped leases, opaque recipient-encrypted cards, finite slots, request proofs and pure validation. Independent of database mutation and gossip protocols; no runtime activation. | None in this contract-only stage; no OpenAPI or schema generator. | Independent version/revision namespace; add generated snapshots and explicit compatibility enforcement before runtime activation. Existing relay and cloud APIs remain unchanged. | None defined for this dormant stage. |
| `contracts/gossip_protocol/` | Dormant v1 R2 log-file publication and peer gossip: shared wire types, signing domains, limits and pure validation. No runtime activation. | None in this contract-only stage; no OpenAPI or schema generator. | Independent version/revision namespace; add generated snapshots and its own compatibility gate before runtime activation. Existing relay contracts remain unchanged. | None defined for this dormant stage. |
| `contracts/mutation_log/` | Signed log entry wire format (`SignedEntry`, 9 kinds), binary signing layout, `AcceptEntry`, and grant book | Embedded into `exemem-relay.openapi.json` via feature `schema` | Governed by the same relay contract gate. | `relay-contract-break-approved` |
| `contracts/exemem_cloud_api/` | Non-relay Exemem cloud HTTP API: device self-registration, billing/payments, developer API keys, app registry publish/inspect/withdraw, and signed static list, rank, and node release documents | `exemem-cloud.openapi.json` | **Backward (deployed CLI skew):** blocking `oasdiff breaking` + tracked changelog (use expand-and-contract on Exemem before retiring fields). | `exemem-cloud-api-break-approved` |
| `contracts/disk_format/` | LastDB format-16 disk versions, all 6 `vendor/laststore` binary formats, 42 HKDF/HMAC/AAD crypto domains & hash tags, home directory layout, single canonical snapshot whitelist, physical collections, KV prefixes, key escaping, and versioned on-disk JSON DTO schemas | `disk-format.manifest.json` | **Full within Format 16 (upgrade + rollback):** blocking constant/list/schema diff (`disk_format_breaking.py`, including `format`, `required_files`/`retired_prefixes`, and rollback hazards on `deny_unknown_fields`). | `disk-format-break-approved` |

## Interface Evolution Rules

1. **Zero shadow types:** runtime crates serialize/deserialize the structs and constants defined here directly.
2. **Expand-and-contract:** add new fields/routes alongside old ones, adopt across the compatibility floor (`MIN_SUPPORTED_*` / pinned nightly), mark deprecated, and retire into permanent `retired_*` tombstones.
3. **Break-glass workflow:** applying a `*-break-approved` label on a PR and re-running `contracts` queries PR labels live via GitHub API (no dummy commit needed); post-merge `main` pushes inherit the merged PR's labels so releases stay green.
4. **CLI `--json` scope:** `contracts/lastdb_api/` defines the Unix-socket HTTP API contract plus three explicitly modeled CLI `--json` shapes (`CliStatusJson`, `CliOpsJson`, `CliOpsSinceJson`, with `CliOpsJson` also snapshotted via `GET /api/ops`); other CLI `--json` outputs are outside the OpenAPI snapshots unless promoted.

## Dormant Bulletin Protocol v1

`bulletin_protocol` defines a generic encrypted discovery board for authenticated app
actors. It shares signing and canonical-JSON primitives with `app_identity_crypto`, with
no dependency on `mutation_log` or `gossip_protocol`. The service handles bounded opaque
cards and explicit authorization; an application's database or peer semantics remain
outside this contract. Payload expiry and DynamoDB TTL cleanup are separate from the
permanent revision fence of a preprovisioned slot.

The crate is a workspace and default member and participates in the existing strict
pure-contract Clippy pass. It adds no runtime route, SDK binding, OpenAPI document,
generated snapshot, feature activation or deployed DynamoDB resource. Before adoption,
add machine-readable snapshots and compatibility enforcement for its own protocol,
then implement the separately reviewed service and client adapters using these types.

## Dormant Gossip Protocol v1

`gossip_protocol` defines the R2 log-file and peer gossip wire contract independently of
`relay_protocol`. The contract-only stage registers no runtime route, transport, feature
activation, OpenAPI document or generated schema snapshot. It does not replace or change
the deployed relay protocol. Rust types and constants remain the canonical wire definition;
the protocol document specifies behavior against those exact definitions.

The crate is a workspace and default member, so the existing CI workspace build and strict
pure-contract Clippy pass compile it. It has no `schema` feature yet. Before runtime adoption,
add machine-readable snapshot generation and explicit compatibility enforcement for this
separate protocol; do not silently include new routes or fields in the relay v1 contract.

## Synchronizing Snapshots & SDK Bindings

Use the single helper script to update all 6 snapshots and all generated TS/Rust SDK bindings in order:

```bash
# Preferred (no local Cargo build — downloads from CI run):
python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>

# Or locally when building Rust crates directly:
python3 scripts/ci/sync_contracts.py --local
```

## Purity Rules

The 8 enforced pure library crates — all 7 crates under `contracts/` (`bulletin_protocol`, `disk_format`,
`exemem_cloud_api`, `gossip_protocol`, `lastdb_api`, `mutation_log`, `relay_protocol`)
plus `app_identity_crypto` — are checked by `scripts/lints/contracts_purity.py`
(invoked by `source_lints.py`) and crate-local `clippy.toml`
(`-F clippy::disallowed_methods -F clippy::disallowed_types`). Existing contracts
also run their optional `schema` feature checks, and `relay_protocol` runs
`presigned` and `schema,presigned` Clippy in CI:
- Per-crate dependency allowlist (no `dev-dependencies`, `build-dependencies`, `build.rs`, or renamed runtime crates).
- No filesystem, network, process, thread, clock, environment, randomness, or global static calls.
- `schemars` (feature `schema`) and `url` (feature `presigned` on `relay_protocol`) must stay `optional = true` and off in `[features].default`.

## Downstream Submodule Note (`EdgeVector/exemem-infra`)

`EdgeVector/exemem-infra` consumes `relay_protocol` and `mutation_log` through its `fold/`
submodule, using `../fold/contracts/relay_protocol` and `../fold/contracts/mutation_log`
from `exemem_service/Cargo.toml`. Future gossip adoption adds the same shared crate with
`gossip_protocol = { path = "../fold/contracts/gossip_protocol" }`; client and service
code must use its types directly rather than copying wire definitions. A future generic
bulletin service similarly adopts `bulletin_protocol` directly, without taking the
database-specific gossip or mutation-log contracts as a dependency.

This contract-only stage does not bump ExeMem's `fold/` pin, add the service dependency,
register an endpoint or deploy a service. Those changes belong to the separately reviewed
runtime implementation.
