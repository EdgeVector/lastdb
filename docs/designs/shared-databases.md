# Design: shared databases

Status: approved by Tom, 2026-11-22; updated for unified sharing stage 2.4 (2026-11-29) and the catch-up at startup (2026-11-30). Describes the code in `lastdb_node/src/log_sync` and `mutation_log`.
Related: `unified-sharing.md` (one path for every database), `signed-log-on-local-machinery.md` (the engine every database runs), `relay-protocol.md` (the relay), `cloud-api.md` (the wire format).

## Principles

1. **One owner per fact.** Each question has one system that answers it. Everyone else asks that system or derives from it.
2. **The store is the truth, and the log is how changes travel.** This holds for every database. A shared database runs the personal database's engine (`personal::engine`): the store keeps the last-writer stamp of each part of a record and one head row for each stream, and the node keeps no history of entries, in memory or in files. What verifying later entries and deciding proposals needs, the store keeps as signed-log rows beside the head rows (`personal::cited`, see "Signed-log rows" below).
3. **The relay is a mailbox, not a judge.** It decides who may deposit an entry. Nodes decide what counts.
4. **A signed entry is never rewritten.** A mistake is answered by a later signed entry.

## Who owns what

| Fact | Owner | Rule |
|---|---|---|
| Does an entry count? | `AcceptEntry` in `mutation_log` | A function of the entry and the publisher's grants. The owner's direct entries, bundles and publisher kinds change records; a write-grant member's direct entries change records on their own stream. |
| May a node deposit an entry? | Relay | The publisher; a member holding `submit` that appends proposal `data`; or a member holding `write` that appends direct `data` on its own stream. |
| Order and continuity | The device stream | Consecutive `writer_seq`, each naming the previous hash. |
| A record's value, author and revision | The store | The latest stamp wins for each part of a record. The revision is node local. |
| Who created a record | The store | `created_by`, kept beside the record. |
| What is pending upload | The spool | The spool entries past the relay's acknowledgement: an owner device's writes and decisions, or a member's proposals. |
| What a database shows | The store | The accepted entries, applied with their stamps as they arrive. |
| What happened to a proposal | The publisher | A direct entry that cites it, or a `heads` entry that cites it. |

## Roles

| Role | May do | Publisher accepts |
|---|---|---|
| `read` | Read the log. | Nothing. |
| `submit` | Propose on the member's own stream. | A create, and a change to a record the member created. |
| `write` | Sign direct entries on the member's own stream; put blobs. | Not via proposal: the member publishes directly. |

Tom, 2026-12-03: direct versus proposal writes are decided by grants only
(`write` = direct on own stream, `submit` = proposal); no birth policy, no
database kinds. Readers and the publisher discover every write-grant member's
direct stream. `any` carries `read` only.

## Publisher write path

The owner's store captures its writes, as the personal database does.

1. The store validates the write and, inside the same commit, seals it with the database's read key and signs it as the next entry of this device's stream (`database_author`, `DatabaseAuthor::of_owned`). The entry goes into the spool with the record; a write that cannot be signed is not committed. Schema declarations are signed the same way. The birth of a database this device minted is signed on a device derived from the node key and the database id, outside the spool.
2. The engine's turn (`personal::owned_turn`, `engine::turn_of`) sends the spool with the personal sender, reads the other owner devices' streams and the members' proposal streams from their head rows, applies each entry with its stamps, decides the proposals in the inbox, and renews the grants that are due.

A grant, a proposal decision and a `heads` entry are signed through the store as well, as an entry with no records (`append_log_entry`), so they share the one stream and its order.

Every shared database has a birth. A create without a key picks a random database key and salt and writes `log-sync/<id>/birth.json` (`database_birth::mint`). A create with an `Idempotency-Key` is a retry key: the database key seed is HKDF-SHA256 of the node seed with `info` `lastdb:shared-database:v1:keyed-seed:` and the key, the birth salt uses `...:keyed-salt:` and the key, and the birth is authored at time 0 (`database_birth::keyed`). A retry therefore returns the same database, and every device of the owner that uses the same key signs byte-identical births, so nothing equivocates.

A second publisher device under the same node key joins an existing database with `databaseId` on create and has no `birth.json`. Its store opens with capture, but it refuses writes and schema declarations with 503 `birth_pending` and `Retry-After` until the birth pulled from the relay is in its store (`share/cited/birth`); then it signs on its own device stream. No other owned shared database is ever without a birth, so no write is stored unsigned. A database made by an older build with an app-chosen id has no birth and is moved by a one-time copy into a new database.

## Proposal path

1. A member calls the one write call, `POST /v1/write`, with one mutation (an `Idempotency-Key` names the proposal). Its key may only propose, so the write becomes a proposal. The member's device first runs the record rule the owner will run (`mutation_log::proposal_may_write`, with its inputs built by `log_sync/proposal/rule.rs` on both sides) on what its replica holds: its role now, the record's `created_by`, and the record's winning stamp. A change the owner would not accept is refused at once (403 `not_record_creator`, 409 `expected_state_mismatch`), and nothing is signed or sent (`acceptance-rules.md`, section 3a). The check is a prediction, and the owner still decides. The node seals the change to the owner's node key, not with the read key, so no other member can read it (`cloud-api.md`, "Proposals are sealed to the owner"). The replica's store signs a `data` entry with `stream = proposal` as the next entry of this device's stream and puts it in the replica's spool (`append_log_entry`), in one commit with its `share/mine/<idempotency key>` row. The entry cites the birth and the newest grant to this member. The same key with the same body returns the same entry; with a different body it is a conflict. A proposal carries the change (`create`, `replace` or `delete`) and the stamp of the write that won the record on the replica (`{"type":"stamp","stamp":...}`), or `{"type":"absent"}` for a create. The owner's store keeps the same stamp for the same write, so the check needs no entry hash.
2. The member's turn sends the spool. The relay stores it when the member still holds `submit` or `write`. Other members also receive it, since the publisher's decision cites it, but only as ciphertext they cannot open.
3. An owner device reads the member streams. Each proposal that counts becomes an inbox row (`share/inbox/<lamport>/<hash>`). After the read, the device decides each inbox row once, in the order the members signed them (Lamport order). The decision deletes the inbox row and writes `share/decided/<hash>` in its own commit, so a restart never decides a proposal twice, and an entry from another owner device that decided it first takes it out of the inbox too:
   - Accepted: the change is an ordinary owner write. The store validates it and signs it in the commit (capture), as a direct entry that cites the proposal and names it in `incorporated_from`. An acceptance is never committed without its entry. Its mutation id is `accept-<proposal entry hash>` on every owner device. The proposing member is the record's writer.
   - A proposal whose Lamport value is at or past the owner's clock waits for a later turn, with the rest of its stream, because the accepting entry must order after it.
   - Not accepted: the publisher signs a `heads` entry that cites the proposal. This happens when the grant does not allow it (the role at the proposal's order value; a `submit` member may change only a record whose `created_by` is its key), or when the record's winning stamp is no longer the one the proposal expected.
   - A failure that is not about the proposal (storage, signing) decides nothing; the next turn retries.
4. The member reads the decision from the publisher's stream and keeps it as a `share/decided/<hash>` row. `POST /api/databases/{id}/write/status` answers from the `mine` and `decided` rows:

| Status | Meaning |
|---|---|
| `pending` | The publisher has not decided, or its decision has not arrived. |
| `published` | A publisher direct entry cites the proposal. Final. |
| `not_accepted` | A publisher `heads` entry cites the proposal. Final. |
| `unknown` | This node holds no such proposal. |

A proposal never changes the member's own copy. The record changes on the member only when the publisher's accepting entry arrives.

## Schemas

The publisher's store signs a `schema` entry in the commit that declares or changes a schema, so a schema with no record yet still reaches a receiver. A receiver's store holds only the schemas the owner's entries declare.

## Signed-log rows

A shared database keeps no files of entries. Its store keeps, under `share/`, as signed-log rows that commit with the head row of the entry they describe (or with the entry this device signs):

| Row | Holds |
|---|---|
| `share/cited/birth` | The signed birth, which names the owner. |
| `share/cited/<hash>` | The header stub of a grant or a proposal that later entries cite. |
| `share/grant/<grantee>/<hash>` | Each owner grant. The rows rebuild the grant book. |
| `share/inbox/<lamport>/<hash>` | An owner device only: a proposal no owner device decided yet. |
| `share/decided/<hash>` | `published` or `not_accepted`. A member keeps it only for its own proposals. |
| `share/mine/<idempotency key>` | A member's own proposal. |
| `share/relays`, `share/heads` | The owner's latest relay list and device heads. |

A restart replays nothing: the rows, the head rows and the spool agree. `birth.json` under `log-sync/<id>/` holds the birth salt of a database this device minted (`../home-format.md`).

A device that is behind what the relay kept after the owner's snapshot (`log.read` answers 410) takes that snapshot in the same home. A device that already wrote or proposed keeps its own stream: its numbering goes on, its unsent entries are sent, and a member keeps the status of its proposals (the `share/mine` rows are kept with the stream). The catch-up runs when the node starts, before it serves, with the code the personal database uses; a running node that reads behind restarts in place (`catch-up-at-startup.md`). While a database is not caught up, `/api/status` says so in `cloud_sync.databases.<id>.catch_up`.

## What is not built

- There is no `lease` entry kind. There is no revoke either: grants only add, and a grant ends only when its `until_ms` passes (Tom, 2026-11-28). Member direct writes are grant-driven (`write`), not a separate database kind (Tom, 2026-12-03).

## Files (built)

There is no difference between a shared database and a personal multi-device
database for file blobs. When you share a database, the receiver has the same
database. The file is sealed by that same database's read key, the same way.
The only distinction in the log is that an entry shows it was written by a
different user node and device id (one log per `(node_key, device_id)`).

The publisher's direct writes (`/v1/write`)
may attach an external `file` and an `inline_file`. Authoring, sealing, staging,
relay `blob_put` / `blob_get`, and apply all go through one path:
`Sealer` + `record_files` + `seal_record_file`. There is no share-specific
branch, key choice, or file code path. A proposal that carries a file or
inline file is still refused (`blob.put` is publisher or write-grant only).

Shared `data` and `schema` entry payloads are sealed at write time with the
database read key (the same key an open read link delivers). Only that sealed
form is stored and uploaded. Proposals are the exception: they are sealed to
the owner's node key, so only the owner's devices open them. Bundles keep their
own encrypted blobs.
