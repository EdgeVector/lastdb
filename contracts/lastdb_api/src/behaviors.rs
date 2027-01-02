//! Behaviors of the app API that an installed app may rely on.
//!
//! The OpenAPI snapshot states the shape of the app API. This list states what the node
//! does behind that shape. Together they are the app contract: the only thing LastDB and
//! an app share. LastDB proves every entry on every build with
//! `scripts/operations/app_contract_conformance.py`, which uses a sample app of this
//! repository. An app proves itself on a released LastDB in its own repository. LastDB CI
//! never installs or runs a registry app to learn whether it kept the contract.
//!
//! Change rules:
//!
//! - An entry is a promise for the life of an app API version. Add an entry at any time.
//!   Its `since` is the `APP_API_VERSION` that first promised it.
//! - A `promise` may be made sharper. It may not be made weaker.
//! - Remove an entry only together with a higher `APP_API_VERSION`. A node serves one app
//!   API version, so the removal ends support for apps built against the old one.
//!   `scripts/ci/check_contracts.py` refuses a removal without it.
//! - Every entry has exactly one case of the same id in the conformance script, and
//!   the script fails on an entry without a case and on a case without an entry.
//!   The `shared-` entries need several nodes and a relay: their case is the shared
//!   database proof of this repository, which the same script runs.
//! - When an app breaks on a build that passed conformance, add the missing entry and
//!   its case here. Do not add the app to LastDB CI.
//!
//! `scripts/lints/api_surface.py --write` copies the list into
//! `contracts/snapshots/lastdb-api-surface.json` as `app_behaviors`. Keep each entry in
//! the one-line-per-field layout below: that script reads this file as text.

/// One promised behavior of the app API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppBehavior {
    /// Stable identifier. The conformance case has the same id.
    pub id: &'static str,
    /// The `APP_API_VERSION` that first promised this behavior.
    pub since: u32,
    /// What an app may rely on, in one sentence.
    pub promise: &'static str,
}

/// Every behavior the app API promises to an installed app.
pub const APP_BEHAVIORS: &[AppBehavior] = &[
    AppBehavior {
        id: "write-read",
        since: 1,
        promise: "A write that is acknowledged is returned by a read of its primary key.",
    },
    AppBehavior {
        id: "range",
        since: 1,
        promise: "A read under one hash returns its records in range order, within the given bounds.",
    },
    AppBehavior {
        id: "alternate-key",
        since: 1,
        promise: "A read through a field marked as an alternate key returns exactly the records that carry that value.",
    },
    AppBehavior {
        id: "batch",
        since: 1,
        promise: "One request with several reads or writes answers each one; a batch of writes is all or nothing.",
    },
    AppBehavior {
        id: "keys-listing",
        since: 1,
        promise: "The paged listing of a schema's primary keys returns every key once.",
    },
    AppBehavior {
        id: "grant",
        since: 1,
        promise: "An app reads and writes only the schemas of its grant; anything else is refused with the stated error.",
    },
    AppBehavior {
        id: "declare",
        since: 1,
        promise: "Declaring a compatible schema again keeps existing records readable.",
    },
    AppBehavior {
        id: "errors",
        since: 1,
        promise: "Each refusal has the documented status and error shape.",
    },
    AppBehavior {
        id: "mailbox",
        since: 1,
        promise: "The mailbox extension is required, statements bind app and purpose, sealed plaintext is app-scoped, and invalid explicit paid targets are refused before cloud access.",
    },
    AppBehavior {
        id: "managed-extensions",
        since: 1,
        promise: "A managed install can grant the advertised app API extensions; an unknown extension is refused without changing an installed app.",
    },
    AppBehavior {
        id: "managed-step-stdio",
        since: 1,
        promise: "Managed app lifecycle steps can inspect and write their inherited stdout and stderr; on macOS, a step cannot replace its managed log, read its contents, or inspect another app's log.",
    },
    AppBehavior {
        id: "bound-capability-socket",
        since: 1,
        promise: "A per-app capability socket bound directly or through `app_bind` serves `GET /app/v6/version`, enforces the bound app's grant regardless of `X-LastDB-App`, and pins reads and writes to its bound database.",
    },
    AppBehavior {
        id: "changes-feed",
        since: 1,
        promise: "An app granted `changes` reads numbered record writes and deletes in commit order with `after`, `through`, `head`, `deleted`, and `schemas` filtering.",
    },
    AppBehavior {
        id: "record-files-and-inline",
        since: 1,
        promise: "A record links an external file outside the node home, reports its path on `file: true` and clears it on null, and stores an `inline_file` with its SHA-256 and base64 bytes.",
    },
    AppBehavior {
        id: "file-transfer-progress",
        since: 6,
        promise: "`GET /app/v6/features` lists `transfersProgress`, and `POST /app/v6/transfers` returns active attached-file transfers keyed by content SHA-256 with direction, byte counters, optional chunk counters, and state.",
    },
    AppBehavior {
        id: "compound-alternate-key-order",
        since: 1,
        promise: "A compound `order_by` alternate key returns records in its declared typed order across range bounds and paged cursors.",
    },
    AppBehavior {
        id: "asymmetric-access-and-restricted-schemas",
        since: 1,
        promise: "Read and write schema grants are enforced independently, and an app with read grants can call `databases` `schemas` without the `databases` extension, seeing only its granted read schemas.",
    },
    AppBehavior {
        id: "sorted-field-range",
        since: 1,
        promise: "A field marked `sorted` lists non-null records in its declared typed ascending or `largest_first` order across bounds, `keys_only`, and paged cursors without a hash.",
    },
    AppBehavior {
        id: "wildcard-schema-access",
        since: 1,
        promise: "A `*` read or write grant authorizes all schemas independently for `/app/v6/read`, `/app/v6/write`, restricted `databases` `schemas`, and `changes`.",
    },
    AppBehavior {
        id: "record-author-attribution",
        since: 1,
        promise: "A record reports the node's 64-hex public key as `created_by` and `updated_by` on point, range, and alternate-key reads, preserving `created_by` across replaces.",
    },
    AppBehavior {
        id: "dynamic-field-key-evolution",
        since: 1,
        promise: "Re-declaring a schema adds, changes, or removes `alternate_key` and `sorted` marks and backfills existing records, while cross-namespace declarations may only add sparse marks and cannot modify or clear existing ones.",
    },
    AppBehavior {
        id: "managed-app-launcher",
        since: 1,
        promise: "A managed app launched through `lastdb app run` or its installed command link receives `LASTDB_APP`, `LASTDB_APP_DATA`, and a bound external `LASTDB_SOCKET_PATH` that enforces its schema grant.",
    },
    AppBehavior {
        id: "restart",
        since: 1,
        promise: "All of the above hold after a clean stop and start and after a crash.",
    },
    AppBehavior {
        id: "shared-write",
        since: 1,
        promise: "In a shared database the same write call answers by what the node's key may do there: applied, pending with a mutation id, or refused; `write_status` then answers pending, published or not accepted for that id.",
    },
    AppBehavior {
        id: "shared-read",
        since: 1,
        promise: "A write that is applied or published in a shared database is returned by the same read call on every node that accepted the share, and still after that node restarts.",
    },
];
