# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here; generated machine-readable snapshots
live under `contracts/snapshots/` and are checked in CI against the crates and against `main`.

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification.

## Structure

| Path | Contract | Generated Snapshot(s) | Change Policy |
|---|---|---|---|
| `contracts/relay_protocol/` | Exemem Relay v1 HTTP routes, headers, bodies, errors, revision/feature negotiation, and trim/drop rules | `contracts/snapshots/exemem-relay.openapi.json` | Additions-only under `/relay/v1/` (`oasdiff` + `REVISION` bump; intentional schema-tightening/break requires label `relay-contract-break-approved`) |
| `contracts/mutation_log/` | Signed log entry wire format (`SignedEntry`, 9 kinds), binary signing layout, `AcceptEntry`, and grant book | Embedded into `contracts/snapshots/exemem-relay.openapi.json` via feature `schema` | Governed by the same relay contract gate |

Planned additions in this directory (stabilization plan):
- `contracts/lastdb_api/` → `lastdb-app-api.openapi.json` (Tier 1: strict additions-only), `lastdb-owner-api.openapi.json` (Tier 2: tracked diff), `lastdb-api-surface.json`
- `contracts/disk_format/` → `disk-format.manifest.json` (versions, magics, HKDF domains, layout, snapshot whitelist, KV prefixes, versioned disk DTO schemas)
- `contracts/exemem_cloud_api/` → `exemem-cloud.openapi.json` (non-relay Exemem auth/billing/dev-keys, app registry, rank, and node release lists)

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
