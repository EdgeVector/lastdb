# LastDB Canonical Contracts

This directory is the single source of truth for LastDB's external and on-disk contracts.
Every contract is defined in pure, no-I/O Rust code here. Generated machine-readable snapshots
for the existing runtime contracts live under `contracts/snapshots/` and are checked in CI by
the `contracts` job (`scripts/ci/check_contracts.py` in
`.github/workflows/ci-required.yml`).

**Clean-slate protocol (Tom, 2026-12-14).** CI no longer holds a contract to its earlier
shape. The version rules 1 and 2 below, the additive-only rule of the frozen commands,
the closed-record audit of the documents, the pinned documents of relay
protocols 1 to 3, the signing vectors and the comparison with the deployed LastDB Cloud are
removed from CI. CI checks that each committed snapshot equals what the crates
generate, and a changed disk format manifest or schema id comes with a higher `HOME_FORMAT`
(the home marker's writer format; `HOME_MIN_READER` rises only for a change an older build would
misread, and `lastdb upgrade` refuses a build below a home's minimum reader format). The
text below about rules 1 and 2, frozen forms and relay compatibility describes the contracts
before the clean slate. SDK publication has its own check below.

**SDK publication.** When either socket OpenAPI document or `contracts/lastdb_api/src/`
changes, `sync_contracts.py` prepares a new version for the TypeScript SDK, Rust client
and Rust types together. The required contracts job compares them with the base commit,
including the exact Rust dependency and lock entries. See the [release runbook](../docs/runbooks/app-sdk-release.md).

**Unified protocol byte vectors.** `contracts/mutation_log/vectors/protocol.json` holds one
signed frame for each log label of the unified protocol, one frame of a label the build does
not know, the database id and the fixed stream names, with the signing keys. The
`protocol-vectors` program of `mutation_log` writes it and checks every frame against the
frame codec; the `contracts` job requires the committed file to equal its output.
`contracts/mutation_log/vectors/keys.json` holds the vectors of the Unified key rule
(`derive`) and the Unified encryption wrapper (sealed, and sealed to a key). The
rule and the wrapper are defined in `contracts/unified_crypto`, and its
`unified-crypto-vectors` program checks them against the file in the same job.

Markdown documents under `docs/` explain behavior, workflows, and examples, and are never the
normative wire or disk specification. This file states the rules; the crates and the snapshots
are the contract.

## The five contracts

CI regenerates each snapshot from the crates and requires byte equality. Each contract has one
version number. Until 2026-12-14 `scripts/ci/check_contracts.py` held it to one of two rules
against the base commit; now only `HOME_FORMAT` has a rule (it rises when a Home snapshot changes; `HOME_MIN_READER`
rises only with a declared reason).

| Contract | The two sides | Number | Snapshot | Rule |
|---|---|---|---|---|
| App socket | an installed app, the node | `APP_API_VERSION` | `lastdb-app-api.openapi.json` | 2 |
| Owner socket | the `lastdb` CLI, the daemon (one build), owner SDK clients | `API_VERSION` | `lastdb-owner-api.openapi.json` | 2 |
| Relay and signed entry | a node, LastDB Cloud; a node and another member's node, through stored entries | `relay_protocol::PROTOCOL` | `lastdb-cloud-relay.openapi.json` | 2 |
| Cloud API | a node or CLI, LastDB Cloud | `CLOUD_API_VERSION` | `lastdb-cloud.openapi.json` | 2 |
| Home | a node and its own disk | `HOME_FORMAT` | `disk-format.manifest.json`, `schema-ids.json` | 1 |

- **Rule 1** (the two sides are one build, or the bytes are stored): the snapshot changed if and
  only if the number changed. Both sockets exclude description text from the version
  decision. Regeneration compares every byte, including prose.
- **Rule 2** (the two sides are released apart): what exists never changes. A new path, schema or
  action is an addition and needs no new number. A change to anything that exists, or a removal,
  needs a higher number, and a higher number without such a change is refused. `description` text
  is not a shape.

An action addition must extend both action maps together. Its new request type must
select the new action as a required field, and its reply must belong to the corresponding reply union. An existing
action keeps its request and reply types. Other unions, including read results, stay closed.

A number only rises. The five numbers are edited by hand, and the gate fails in both directions, so
a number cannot drift from its snapshot. A run of the gate without a base commit fails.

Who checks which number:

- **App clients** check `APP_API_VERSION` only. A node binds only an app whose manifest
  declares it, the registry files a listing under it, and `checkVersion()` / `check_version()`
  compare nothing else. The major version of `@lastdb/app-sdk`, `lastdb_app_client` and
  `lastdb_api` is `APP_API_VERSION`.
- **`API_VERSION`** belongs to one LastDB build: the `lastdb` CLI and the daemon. Rust and TypeScript
  owner clients also check it before each administrative call. Health and version
  remain available for discovery. App operations only depend on the app version.
  The CLI snapshot records conflicts and dependencies between arguments alongside
  the flags for each frozen command.
- **A node and LastDB Cloud** are released apart. LastDB Cloud serves everything a released node
  speaks, which rule 2 makes possible: within one `PROTOCOL` and one `CLOUD_API_VERSION` the
  shapes a released node uses do not change. A changed relay shape is a new protocol under a new
  path prefix.
- **A node and its home**: the home marker states a writer format and a minimum reader format. A
  build opens a home when its `HOME_FORMAT` is at least the home's minimum reader format, and
  `lastdb upgrade` refuses any other build. A stored addition raises only `HOME_FORMAT` and needs
  no move; a change an older build would misread raises `HOME_MIN_READER`, and a home that a build
  cannot open is a move to a new home. There is no migration code.

The supplementary `lastdb-api-surface.json` contains only app behavior promises and
frozen command definitions. Read routes, capabilities, extensions and versions from
the corresponding OpenAPI documents. A default and a named database operation share
one declaration. Both paths retain their operation IDs and database selection rules.

## Route paths carry the contract version

Tom, 2026-12-15: "I don't want the route version and the API version to disagree."
(decision-2026-12-15-route-path-version-equals-contract-version). Each route prefix is built
from its contract's version, which is written once, in a macro of the contract crate:

| Contract | Prefix | Written in |
|---|---|---|
| App socket | `/app/v<APP_API_VERSION>/` | `app_api_version!` in `lastdb_api/src/version.rs` |
| Owner socket | `/api/v<API_VERSION>/` (health included) | `owner_api_version!` in `lastdb_api/src/version.rs` |
| Relay | `/relay/v<PROTOCOL>/` | `relay_protocol_version!` in `relay_protocol/src/lib.rs` |
| Cloud API | `/v<CLOUD_API_VERSION>/`, `/mailbox/v<CLOUD_API_VERSION>/` | `cloud_api_version!` in `lastdb_cloud_api/src/lib.rs` |

Cloud and the registry accept the previous paths for released clients and existing
webhook registrations. Enable the new paths on both services before switching
callers. Retire an old path once its callers have migrated.

Signed files have their own format versions. App lists use `/lists/v3`, rankings
use `/rank/v2` and node releases use `/node/v2`. Each path and its grammar
constant come from the same macro. Older readers keep their original trees.
In a catalogue URL, `{api_version}` still selects the app API supported by the listed releases.
The two permanent object links `/m/{address}` and `/d/{address}` use the separate
`mailbox_origin` and stay unchanged.

`API_VERSION` was reset from 72 to 1 on 2026-12-15 and follows rule 2 since: it used to rise on
every change, additions included. No version rises for an addition. `scripts/ci/route_versions.py`
(in `ci-required`) refuses a route string that names another version of its family, a route
document path outside its prefix, a hand-written version in a Rust route table, and a version that
rose against the base while every base path and schema stayed the same.

The node also answers the unversioned forms that released apps, SDKs and builds send (`/app/...`,
`/api/...`, `/health`) as aliases of the current paths. They are listed, each with its reason and
retire step, in `lastdb_api/src/route/aliases.rs`, and retire after move day
(`scripts/one-time/README.md`). A CLI call of `any_build` (the home copy, the upgrade steps) that
gets 404 `no route has this path` from a daemon of an older build sends the alias form once more.
The registry files listings and SDK majors by `APP_API_VERSION`.

Group incompatible changes to the same contract into one release. Preserve
released snapshots. Check the registry and dependent apps before upgrading
an installation. A new route or schema can be added within the current
version when it leaves existing operations and types unchanged. Publish newer
SDK packages for those additions so clients can use them. The SDK major stays
equal to `APP_API_VERSION`.

## Crates and snapshots

The canonical job checks every OpenAPI document for a matching version,
unique operation IDs, success responses, local references that resolve
and closed records whose required members are declared. Typed dictionaries
remain available for data keyed by names supplied at runtime. The disk
manifest receives the same record and reference checks. An app behavior
keeps its ID and introduction version within a release line.

| Path | Contract | Generated Snapshot(s) |
|---|---|---|
| `contracts/lastdb_api/` | The LastDB wire format: every route of the app socket (`/app/v6/*`, `/app/v6/x/*`) and the owner socket (`/api/v2/health`, `/api/v2/*`, `/api/v2/databases/{database}/*`) as a marker type in `route.rs` (`ROUTES`), every request and reply body, the one `ErrorEnvelope`, the app manifest (`AppManifest`), the launch environment (`LaunchEnvironment`), versions, capabilities, extensions, and limits | `lastdb-app-api.openapi.json`, `lastdb-owner-api.openapi.json`, `lastdb-api-surface.json` |
| `contracts/relay_protocol/` | Relay protocol 5 (`/relay/v5/`), the one protocol, with paths generated from `ROUTES`, request and reply types, the request signature under the label `cloud.request`, binary log segments, bundle limits, `SnapshotManifest`, `StoredRow` and trim/drop rules. | `lastdb-cloud-relay.openapi.json` |
| `contracts/mutation_log/` | The signed log entry: a frame (`frame.rs`, `SignedEntry::from_frame`), read as the exact bytes its writer signed and never encoded again, a frame of an unknown label as `SignedEntry::NotUnderstood` (kept and passed on, never applied), database creation (`author_creation`, `check_creation`), committed vectors (`vectors/`), `AcceptEntry`, and grant book | Embedded into `lastdb-cloud-relay.openapi.json` via feature `schema` |
| `contracts/lastdb_cloud_api/` | Non-relay LastDB Cloud HTTP API as marker types in `route.rs` (`ROUTES`): signed device self-registration (`cloud.register`, nonce, environment), billing/payments, developer API keys (revoke is `DELETE /v5/developer/api-keys/{prefix}`; keys are opaque), anonymous `POST /v5/usage` (`usage_events::UsageEvent`), app registry publish/inspect/withdraw, signed static list/rank/node release documents, and the encrypted mailbox upload (`mailbox.rs`; paid accounts; write-once `m/<address>`, owner-bound `d/<address>`, address-bound vouchers; public read URLs). Every refusal is the one `CloudApiError` (`error.rs`): one snake_case code, `retryable`, optional `retry_after_ms` and `request_id`. Replies and refusals are read tolerantly; requests strictly. The Stripe webhook and the registry's developer key check are internal Cloud routes, outside this contract. The validated account scalars (`scalar.rs`: account identity, 64-hex id and digest, decimal integer) have no route of their own. OpenAPI `paths` come from `ROUTES`. | `lastdb-cloud.openapi.json` |
| `contracts/usage_events/` | The one allowlist of anonymous usage events: each event, key and value comes from a fixed list, and nothing holds free text. The client builds every event through it and LastDB Cloud rejects any other. The schema of `UsageEvent` is built from the same lists: one closed `oneOf` branch per event, with its event name, its property keys and their values, and `channel`, `os` and `arch` as closed enums. | In `lastdb-cloud.openapi.json` as the body of `POST /v5/usage` |
| `contracts/lastdb_api_openapi/` | Unpublished generator that emits the app and owner OpenAPI snapshots from `lastdb_api` types and `ROUTES`. | `lastdb-app-api.openapi.json`, `lastdb-owner-api.openapi.json` |
| `contracts/openapi_emit/` | Shared route-table-to-OpenAPI helpers and the one schemars normalizer (`anyOf`→`oneOf`, `x-lastdb-keep-any-of`, `$ref` rewrite) used by `lastdb_api_openapi`, `lastdb_cloud_api`, and `relay_protocol`. Not published. | None; consumed by the three OpenAPI emitters |
| `contracts/encrypted_mailbox/` | Generic encrypted mailbox and Deliver: fixed object addresses, secrets, Deliver links, the object envelope, seal framing, and header-bound signing checks. Pure Rust, no I/O or invitation policy. | None for this crate. The upload, voucher, and legacy-named invite-upload transport routes are in `lastdb-cloud.openapi.json`. |
| `contracts/disk_format/` | LastDB disk versions, all 6 `vendor/laststore` binary formats, 41 HKDF/HMAC/AAD crypto domains & hash tags, home directory layout, single canonical snapshot whitelist, physical collections, KV prefixes, key escaping, and the type of every stored file and row. Stored records reject unknown members. Optional members are omitted unless the signed body or upgrade handoff schema explicitly permits null. The manifest is built from the crate's own items: each constant of a `manifest_consts!` block, and each file and row of `src/stored.rs` with the schema of its type. `scripts/lints/disk_manifest.py` refuses a stored type or constant that is not in it | `disk-format.manifest.json` |
| `schema_service/crates/schema_types/` (`schema_id`) | The schema id: SHA-256 of `lastdb:schema-id:v2\0` and the JCS form of each schema's identity document (name, primary key, field names and types, `file_required`). One id is the catalog identity and the portable definition id. The snapshot pins real definitions, their documents and ids, so an id that moves fails CI. | `schema-ids.json` |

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
  `APP_API_VERSION`.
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
   restates a body shape with its own struct or reads one through `serde_json::Value`. Two
   values are open JSON: record field values, and the app's own `payload` of a mailbox call
   (`AnyJson`), which LastDB carries without reading it.
2. **Closed objects:** every request and reply object refuses unknown fields, including a signed
   catalogue entry (`VersionedInterfaceListEntry`). An unknown field refuses that entry (and the list that
   carries it). Every refusal, at
   every status, is one `ErrorEnvelope` with a closed `ErrorCode` and a typed `ErrorDetail`.
   The Cloud API has the same rule with its own type: every refusal is one `CloudApiError` with
   a closed `CloudErrorCode` (`contracts/lastdb_cloud_api/src/error.rs`). The node and the CLI
   decode that type and match the code; they never match the text of a refusal or infer a
   meaning from a status alone. A non-2xx answer that is not that type is the undeclared
   refusal (`CloudReplyError::Undeclared`): the status is reported and nothing is read from
   the body.
   `ErrorCode` also names the HTTP status and the default `Retry-After` of each code; the node
   and the OpenAPI snapshot read both from there. The closed crates are `lastdb_api`,
   `lastdb_cloud_api`, `relay_protocol`, `encrypted_mailbox`, and the signed proposal documents of
   `mutation_log`.
3. **One version per contract:** a shape change to `lastdb-owner-api.openapi.json`
   bumps `API_VERSION` in the same change; a change to something that exists in
   `lastdb-app-api.openapi.json` bumps `APP_API_VERSION` (see [The five contracts](#the-five-contracts)).
   `lastdb_api` has no old formats, no fallbacks, no minimum supported versions and no
   compatibility shims.
4. **Other contracts:** `relay_protocol`, `mutation_log`, `lastdb_cloud_api` and `disk_format`
   follow the same rule: no old formats and no read fallbacks. The exceptions are the ones listed
   under [Declared exceptions](#declared-exceptions), and no others.
5. **CLI `--json` is contract:** a CLI `--json` output that programs read is a closed type of
   `contracts/lastdb_api/` and is in `lastdb-owner-api.openapi.json`, so a change to it bumps
   `API_VERSION` like any socket type. The outputs live in `cli/` (`app`, `app_local`,
   `app_outputs`, `cloud`, `developer`, `home`, `node`, `upgrade`), plus `CliStatusJson`, `CliOpsJson` (also served as
   `GET /api/v2/ops`) and `CliOpsSinceJson` in `sdk_routes.rs`. The CLI prints these types and
   defines no output struct of its own named `*Json`, `*Report` or `*Output`
   (`scripts/lints/contract_use.py`). An output that embeds a whole document of another contract
   (an install receipt, a signed registry document) takes that document as a type parameter
   (`cli/app_outputs.rs`), and the owner OpenAPI generator fills it with the contract type; a
   small output restates the fields it prints instead.
6. **Generated SDKs:** the TypeScript SDK and the Rust client are generated from the snapshots
   and have the same methods. The only hand-written code in each is one transport function.
7. **Unused surface is deleted.** A route, command or type nothing uses is removed, not kept for
   later. The JSON type of a deleted CLI command leaves the contract with the next version of
   that contract, because a snapshot change moves a number.
8. **No names of other apps or repositories in product source.** A sibling app is found through
   its manifest dependency and the app registry.

## What LastDB defines for sharing, and what it does not

LastDB provides grants and the mailbox. Sharing belongs to the app that does it.

- **A grant is a signed log entry** (`mutation_log`): a grantee (one node key, or anyone), a role
  (read, submit or write) and an end time. `mutation_log::admit` is the one admission rule; the
  relay and every node apply it to every request and every entry.
- **An app sets grants** through the app socket: the `grant` and `remove_member` actions of
  `POST /app/v6/x/databases`. No CLI command grants access.
- **The content key link is a node operation.** `share_link` and `accept` on the same route export
  and import a database's content key. A link gives no access; the grant does.
- **Contacts, invitations and the list of people a database is shared with are the app's.** An
  app builds and checks its own contact with the mailbox actions `identity`, `sign` and `verify`
  of `POST /app/v6/x/mailbox`. LastDB has no CLI for members.

## The CLI

- A `--json` output that programs read is contract (rule 5).
- The commands other programs call keep their name, arguments, exit codes and `--json` output
  under rule 2: what exists does not change, and a new command or flag is an addition. Owner and
  operator commands may change with the build.
- The frozen commands are marked in `lastdb_node/src/bin/lastdb/cli_defs/frozen.rs` (`FROZEN`):
  the path, the exit codes and the `--json` types. The arguments come from the clap
  definitions. Every JSON output must identify a schema in the owner, app, cloud or
  home document. An unresolved type or nested reference fails CI, even on a new command.
  A command can document its existing failure response by adding a `failure_type`.
  Once declared, that binding and its nested schemas follow the same compatibility
  rules as the success response. For `app publish --dry-run --json`, the CLI prints
  `PreviewSummary` on success or `PreviewFailed` on a failed preview stage.
  A successful preview has `ok: true`. A check returns `PublishCheckSummary`
  with `sent: false` whether it passes or fails. With `--prepare FILE --json`,
  the CLI prints the same unsigned `PublishAppRequest` that it writes to the file.
  Only a registry publish returns `AppPublishJson`.
  The owner document defines all six app reports in `cli::app_outputs`, including
  the embedded home and cloud types. CI follows their references recursively.
  `lastdb __frozen-commands` prints the list, the `contracts` job writes it into
  `lastdb-api-surface.json` as `cli`, and the contracts job checks that the committed list is
  current. A frozen command, its arguments, its exit codes, its `--json` types
  and the schemas of those types do not change. A new frozen command and a new argument that
  is not required need no number. CI rejects incompatible CLI changes independently
  of the app and owner versions. Keep the old form and introduce a new command.
- The CLI and the daemon are one build. Before its first owner route on a socket, the CLI
  reads `GET /api/v2/version` once; when `api_version` differs it ends with the typed
  `version_mismatch` that names both builds. The home copy and the upgrade steps work across
  two builds and do not check.

## Declared exceptions

These exist, and no others:

- A legacy stored snapshot manifest may omit `version`. A present version must be a number.
- The refusal checks for retired home layouts stay. They are guards, not readers.
- The members of a signed entry's stored body (`KeyValueRow`, `FileMarkerRow` and the `Accepted*`
  rows of the spool) keep the form the entry was signed in.
- The upgrade handoff retains its nullable fields across releases. A change to that
  exchange requires a new `UPGRADE_HANDOFF_VERSION`.
- Home copy selects the old app paths only for a source advertising an app API below 5.
- `scripts/one-time/strict_move.py` reads an older node as plain JSON for the one move across
  the strict-contract change. It is deleted after that move.

## Relay compatibility

There is one relay protocol, 5 (`/relay/v5/`). An append holds exactly one payload,
either `entries` (frames as base64url text) or `segment`. A segment in a read response
contains only `segment`. The node and the reference relay speak protocol 5 and no other;
no earlier protocol is kept.

## Remaining work

- A developer API key has two spellings, `ldc_` and the older `em_`. The node and LastDB Cloud
  accept both until every `em_` key in use is replaced; then the `em_` spelling is removed
  from both in one Cloud API version.
- The Python verbs of `lastdb dev` are outside the frozen command list.

## Encrypted mailbox

`encrypted_mailbox` is the pure wire contract for generic encrypted mailbox and Deliver objects:
opaque 32-byte object addresses, vouchers, Deliver links, sealed object
headers and seal framing, and header-bound signing checks. Application invitation protocols live
in the calling app; this crate performs no seal decryption or network I/O. `POST /mailbox/v5/upload`,
`POST /mailbox/v5/voucher`, and the legacy-named `POST /mailbox/v5/invite-upload` voucher upload route
are documented on the LastDB Cloud API. `m/<address>` is write-once (refusal code `already_exists`, presigned `If-None-Match: *`); live
`d/<address>` objects are bound to their creating account (refusal code `forbidden` with field
`address` on a cross-account overwrite); vouchers are bound exclusively to their registered `m/<address>`. Public reads use
`GET /m/<hex>` and `GET /d/<hex>` on the environment's `mailbox_origin` (PROD in
`lastdb_node/environments.json`; DEV in runtime `LASTDB_DEV_ENVIRONMENTS_JSON` /
`~/.config/lastdb/dev-environments.json`).
Sync stays on the relay: `log.streams` head listing, then `log.read`.

The hosted upload and public read service belongs to the hosted LastDB Cloud service (not in this repository).

## Synchronizing Snapshots

The snapshots are the reviewed contract and stay committed. Nothing generated from them is
committed: the TypeScript SDK (`npm run generate` in `lastdb_app_sdk`, run by `build`,
`typecheck`, `lint` and `prepack`), the Rust SDK (`lastdb_app_client/build.rs`, at every cargo
build) and the Python script contract module (`scripts/lib/lastdb_contract.py` generates
`lastdb_contract_generated.py` on import when it is stale) are all generated from the snapshots
at build time.

Use the single helper script to update every snapshot (the six generated by crates and the
socket surface):

```bash
# Preferred (no local Cargo build — downloads from CI run):
python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>

# Or locally when building Rust crates directly:
python3 scripts/ci/sync_contracts.py --local
```

## Purity Rules

Every library crate under `contracts/`, plus `app_identity_crypto`,
is checked by `scripts/lints/contracts_purity.py` (invoked by `source_lints.py`) and a
crate-local `clippy.toml`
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

The app contract generates the standalone Python client through
`scripts/ci/python_sdk_gen.py`. Use `connect_app()` for the app socket. See [optional operations and Python apps](../docs/app-api.md#discover-optional-operations).
Historical route translation is confined to migration tools. The namespace
history in `scripts/app_namespace.json` is shared by Python and the Rust CLI.
