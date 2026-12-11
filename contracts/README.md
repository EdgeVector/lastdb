# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here. Generated machine-readable snapshots
for the existing runtime contracts live under `contracts/snapshots/` and are checked in CI by
the unified `contracts` job (`scripts/ci/check_contracts.py` in
`.github/workflows/ci-required.yml`).

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification.

## Structure & Breaking-Change Policy

| Path | Contract | Generated Snapshot(s) | Compatibility Mode & Gate | Break-Glass Label |
|---|---|---|---|---|
| `contracts/lastdb_api/` | The LastDB wire format: every route of the app socket (`/v1/*`, `/v1/x/*`) and the owner socket (`/health`, `/api/*`, `/api/databases/{database}/*`) as a marker type in `route.rs` (`ROUTES`), every request and reply body, the one `ErrorEnvelope`, the app manifest (`AppManifest`), the launch environment (`LaunchEnvironment`), versions, capabilities, extensions, and limits | `lastdb-app-api.openapi.json`, `lastdb-owner-api.openapi.json`, `lastdb-api-surface.json` | **Strict, one version:** any change to the generated documents bumps `API_VERSION` in the same change. A node and a client agree on one `API_VERSION`, and a node binds one `APP_API_VERSION`; there is no supported range and no compatibility shape. The promised behaviors (`behaviors.rs`) are proven by the app contract conformance check. TS (`app_api_types.py`) and Rust (`app_client_types.py`) SDK bindings are checked in CI. | `lastdb-app-api-break-approved` (app socket), `lastdb-owner-api-break-approved` (owner socket) |
| `contracts/relay_protocol/` | LastDB Cloud Relay v1 HTTP routes, headers, bodies, errors, `SnapshotManifest`, revision/feature negotiation, and trim/drop rules | `lastdb-cloud-relay.openapi.json` | **Full (negotiated):** additions-only under `/relay/v1/` (`oasdiff breaking` + semantic `REVISION` bump, ignoring doc-only edits). | `relay-contract-break-approved` |
| `contracts/mutation_log/` | Signed log entry wire format (`SignedEntry`, 9 kinds), binary signing layout, `AcceptEntry`, and grant book | Embedded into `lastdb-cloud-relay.openapi.json` via feature `schema` | Governed by the same relay contract gate. | `relay-contract-break-approved` |
| `contracts/lastdb_cloud_api/` | Non-relay LastDB Cloud HTTP API: device self-registration, billing/payments, developer API keys, app registry publish/inspect/withdraw, signed static list/rank/node release documents, and contract-only encrypted mailbox upload (`mailbox.rs`; paid accounts; write-once `m/<address>`, owner-bound `d/<address>`, address-bound vouchers; public read URLs). | `lastdb-cloud.openapi.json` | **Backward (deployed CLI skew):** blocking `oasdiff breaking` + tracked changelog (use expand-and-contract on LastDB Cloud before retiring fields). | `lastdb-cloud-api-break-approved` |
| `contracts/encrypted_mailbox/` | Generic encrypted mailbox and Deliver: fixed object addresses, secrets, Deliver links, public node contacts, the object envelope, seal framing, and header-bound signing checks. Pure Rust, no I/O or invitation policy. | None for this crate. The upload, voucher, and legacy-named invite-upload transport routes are in `lastdb-cloud.openapi.json`. | Generic transport; application protocols belong to the caller. | None. |
| `contracts/disk_format/` | LastDB format-16 disk versions, all 6 `vendor/laststore` binary formats, 42 HKDF/HMAC/AAD crypto domains & hash tags, home directory layout, single canonical snapshot whitelist, physical collections, KV prefixes, key escaping, and versioned on-disk JSON DTO schemas | `disk-format.manifest.json` | **Full within Format 16 (upgrade + rollback):** blocking constant/list/schema diff (`disk_format_breaking.py`, including `format`, `required_files`/`retired_prefixes`, and rollback hazards on `deny_unknown_fields`). | `disk-format-break-approved` |

## App contract: shape and behavior

The app contract is the only thing LastDB and an installed app share. LastDB
keeps it; an app proves itself against it in its own repository. LastDB CI installs and runs no
registry app.

- **Shape:** the app socket routes of `contracts/lastdb_api/`, snapshot
  `lastdb-app-api.openapi.json`, and the app manifest type `AppManifest` (the `contracts` job).
  An app declares `app_api_version` in its manifest; a node binds only `APP_API_VERSION` and
  refuses any other version with `version_mismatch`.
- **Behavior:** `APP_BEHAVIORS` in `contracts/lastdb_api/src/behaviors.rs`, copied into
  `lastdb-api-surface.json` as `app_behaviors` by `scripts/lints/api_surface.py --write`. Each
  entry is one sentence an app may rely on for the life of an app API version. A behavior is
  added or made sharper at any time; it is removed only together with a higher
  `APP_API_VERSION` (`api_surface.py --check --base`).
- **Proof:** `scripts/operations/app_contract_conformance.py` runs one case per behavior on a
  real node with a sample app of this repository: job `app_contract` of `ci-required` on every
  PR and main push, and the packaged bundle in the nightly release and the stable smoke test.
  A behavior without a case fails the check, and so does a case without a behavior. The
  `shared-` behaviors need several nodes and a relay: their case is
  `scripts/operations/shared_database_proof.py`, run by the same script in the `app_contract`
  job on a `reference_relay` built there. A packaged bundle has no relay, so the release runs
  prove the one-node behaviors only.
- **Escapes:** when an app breaks on a build that passed the check, add the missing behavior
  and its case. Do not add the app to LastDB CI.

## Interface Evolution Rules

1. **One definition, no shadow types:** `contracts/lastdb_api` is the only definition of the
   LastDB wire format. Every server handler, the CLI, the Rust SDK (`lastdb_app_client`) and the
   TypeScript SDK (`lastdb_app_sdk`, generated from the snapshot) use these types. No other crate
   restates a body shape with its own struct or reads one through `serde_json::Value`. Record
   field values are the only open JSON.
2. **Closed objects:** every request and reply object refuses unknown fields. Every refusal, at
   every status, is one `ErrorEnvelope` with a closed `ErrorCode` and a typed `ErrorDetail`.
3. **Version bump on any change:** any change to `lastdb-app-api.openapi.json` or
   `lastdb-owner-api.openapi.json` bumps `API_VERSION` in the same change. `lastdb_api` has no
   old formats, no fallbacks, no minimum supported versions and no compatibility shims.
4. **Other contracts:** `relay_protocol`, `mutation_log`, `lastdb_cloud_api` and `disk_format`
   keep the compatibility modes in the table above. Where a mode is backward-compatible, add new
   fields and routes beside old ones and retire the old ones into `retired_*` tombstones.
5. **Break-glass workflow:** applying a `*-break-approved` label on a PR and re-running `contracts` queries PR labels live via GitHub API (no dummy commit needed); post-merge `main` pushes inherit the merged PR's labels so releases stay green.
6. **CLI `--json` scope:** `contracts/lastdb_api/` also models three CLI `--json` shapes (`CliStatusJson`, `CliOpsJson`, `CliOpsSinceJson`, with `CliOpsJson` also served as `GET /api/ops`); other CLI `--json` outputs are outside the OpenAPI snapshots unless promoted.

## Encrypted mailbox

`encrypted_mailbox` is the pure wire contract for generic encrypted mailbox and Deliver objects:
opaque 32-byte object addresses, vouchers, Deliver links, public node contacts, sealed object
headers and seal framing, and header-bound signing checks. Application invitation protocols live
in the calling app; this crate performs no seal decryption or network I/O. `POST /mailbox/v1/upload`,
`POST /mailbox/v1/voucher`, and the legacy-named `POST /mailbox/v1/invite-upload` voucher upload route
are documented on the LastDB Cloud API. `m/<address>` is write-once (HTTP 409 `already_exists`, presigned `If-None-Match: *`); live
`d/<address>` objects are bound to their creating account (HTTP 403 on cross-account
overwrite); vouchers are bound exclusively to their registered `m/<address>`. Public reads use
`GET /m/<hex>` and `GET /d/<hex>` on the environment's `mailbox_origin` (PROD in
`lastdb_node/environments.json`; DEV in runtime `LASTDB_DEV_ENVIRONMENTS_JSON` /
`~/.config/lastdb/dev-environments.json`).
Sync stays on the relay: `log.streams` head listing, then `log.read`.

The hosted upload and public read service belongs to the hosted LastDB Cloud service (not in this repository).

## Synchronizing Snapshots & SDK Bindings

Use the single helper script to update all 6 snapshots and all generated TS/Rust SDK bindings in order:

```bash
# Preferred (no local Cargo build — downloads from CI run):
python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>

# Or locally when building Rust crates directly:
python3 scripts/ci/sync_contracts.py --local
```

## Purity Rules

The 7 enforced pure library crates — all 6 crates under `contracts/` (`disk_format`,
`encrypted_mailbox`, `lastdb_cloud_api`, `lastdb_api`, `mutation_log`,
`relay_protocol`) plus `app_identity_crypto` — are checked by `scripts/lints/contracts_purity.py`
(invoked by `source_lints.py`) and crate-local `clippy.toml`
(`-F clippy::disallowed_methods -F clippy::disallowed_types`). Existing contracts
also run their optional `schema` feature checks, and `relay_protocol` runs
`presigned` and `schema,presigned` Clippy in CI:
- Per-crate dependency allowlist (no `dev-dependencies`, `build-dependencies`, `build.rs`, or renamed runtime crates).
- No filesystem, network, process, thread, clock, environment, randomness, or global static calls.
- `schemars` (feature `schema`) and `url` (feature `presigned` on `relay_protocol`) must stay `optional = true` and off in `[features].default`.

## Downstream Submodule Note

A downstream repository that pins this repository as a git submodule can consume
`relay_protocol` and `mutation_log` as path dependencies on `contracts/relay_protocol` and
`contracts/mutation_log` inside the submodule. Pin only commits that are reachable from `main`.
Sync stays on the relay. There is no gossip crate to add.
