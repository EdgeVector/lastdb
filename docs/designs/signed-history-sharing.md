# Design: signed-history sharing

Status: approved by Tom, 2026-11-22. Describes the code in `lastdb_node/src/log_sync`, `mutation_log` and `signed_history_materialize`.
Related: `signed-history-single-log.md` (the log and cursor), `relay-protocol.md` (the relay), `cloud-api.md` (the wire format).

## Principles

1. **One owner per fact.** Each question has one system that answers it. Everyone else asks that system or derives from it.
2. **In a shared database the history is the truth, and the store is a view.** A shared database's records are a function of the accepted entries and the publisher's grants. The node keeps that history whole, in memory and in the files below. **In the personal database it is the other way round: the store is the truth, and the log is how changes travel.** The node keeps no history of it, only the last-writer stamp of each record and one head row for each stream, and the relay drops the entries that a snapshot covers (`signed-log-on-local-machinery.md`, `../home-format.md`). The same entries, the same order rule and the same relay serve both. Shared databases are meant to move to the same rows later.
3. **The relay is a mailbox, not a judge.** It decides who may deposit an entry. Nodes decide what counts.
4. **A signed entry is never rewritten.** A mistake is answered by a later signed entry.

## Who owns what

| Fact | Owner | Rule |
|---|---|---|
| Does an entry count? | `AcceptEntry` in `mutation_log` | A function of the entry and the publisher's grants. Only the publisher's direct entries, bundles and publisher kinds change records. |
| May a node deposit an entry? | Relay | The publisher, or a member holding `submit` or `write` that appends `data` (proposals, and direct entries that the nodes count only under a lease) to its own stream. |
| Order and continuity | The device stream | Consecutive `writer_seq`, each naming the previous hash. |
| A record's value, author and revision | History | The winner by Lamport position. The revision is the winning entry's hash. |
| Who created a record | History | The writer of the earliest write by position. |
| What is pending upload | The spool, or the log and its cursor | For a database this node owns, the spool entries past the relay's acknowledgement. For a received database, the entries in `authored.json` past the count in `uploaded.json`. |
| What a database shows | Materializer | The fold of the accepted entries. |
| What happened to a proposal | The publisher | A direct entry that cites it, or a `heads` entry that cites it. |

## Roles

| Role | May do | Publisher accepts |
|---|---|---|
| `read` | Read the log. | Nothing. |
| `submit` | Propose. | A create, and a change to a record the member created. |
| `write` | Propose. | A change to any record. |

A member never signs a direct entry. A `write` grant does not let a member write; it widens what the publisher accepts from it. `any` carries `read` only.

## Publisher write path

The owner's store captures its writes, as the personal database does.

1. The store validates the write and, inside the same commit, seals it with the database's read key and signs it as the next entry of this device's stream (`database_author`, `DatabaseAuthor::of_owned`). The entry goes into the spool with the record; a write that cannot be signed is not committed. Schema declarations are signed the same way. The birth of a database this device minted is signed on a device derived from the node key and the database id, outside the spool.
2. After the commit, the node takes the new entries into the history in memory and into `authored.json` (`owned_capture`), from the bytes the author kept when it signed them. The node does not read its own spool for this.
3. The sender sends the spool through the personal sender (`personal::send_owned`). Before a batch goes out, its entries are taken into the history too, which covers a commit the node did not see end, such as one before a restart.

A grant, a lease, a proposal decision and a `heads` entry are signed through the store as well, as an entry with no records (`append_log_entry`), so they share the one stream and its order.

Every shared database has a birth. A create without a key picks a random database key and salt and writes `log-sync/<id>/birth.json` (`database_birth::mint`). A create with an `Idempotency-Key` is a retry key: the database key seed is HKDF-SHA256 of the node seed with `info` `lastdb:shared-database:v1:keyed-seed:` and the key, the birth salt uses `...:keyed-salt:` and the key, and the birth is authored at time 0 (`database_birth::keyed`). A retry therefore returns the same database, and every device of the owner that uses the same key signs byte-identical births, so nothing equivocates.

A second publisher device under the same node key joins an existing database with `databaseId` on create and has no `birth.json`. Its store opens with capture, but it refuses writes and schema declarations with 503 `birth_pending` and `Retry-After` until the birth pulled from the relay is in the history; then it signs on its own device stream. No other owned shared database is ever without a birth, so no write is stored unsigned. A database made by an older build with an app-chosen id has no birth and is moved by a one-time copy into a new database.

A store of a shared database written by an older build (an `authored.json` and no spool) does not open; copy its records to a new database.

## Proposal path

1. A member calls `POST /api/databases/{id}/submissions` with an idempotency key. The node seals the change to the owner's node key, not with the read key, so no other member can read it (`cloud-api.md`, "Proposals are sealed to the owner"). It signs a `data` entry with `stream = proposal` on its own device stream, names the publisher grants it holds in `seen_heads`, and records the entry in `proposals.json` under the idempotency key. The same key with the same body returns the same entry; with a different body it is a conflict. A proposal carries the change (`create`, `replace` or `delete`) and the history entry it expects to find.
2. The sync loop uploads the entry. The relay stores it when the member still holds `submit` or `write`. Other members also receive it, since the publisher's decision cites it, but only as ciphertext they cannot open.
3. The publisher pulls member streams and decides each undecided proposal once, in the order the members signed them (Lamport order):
   - Accepted: the change is an ordinary owner write. The store validates it and signs it in the commit (capture), as a direct entry that cites the proposal and names it in `incorporated_from`. An acceptance is never committed without its entry. Its mutation id is `accept-<proposal entry hash>` on every owner device. The proposing member is the record's writer.
   - A proposal whose Lamport value is at or past the owner's clock waits for a later turn, with the rest of its stream, because the accepting entry must order after it.
   - Not accepted: the publisher signs a `heads` entry that cites the proposal. This happens when the grant does not allow it, or when the record is no longer the one the proposal expected.
   - A failure that is not about the proposal (storage, signing) decides nothing; the next turn retries.
4. The member reads the decision from the publisher's stream. `POST /api/databases/{id}/submissions/status` answers:

| Status | Meaning |
|---|---|
| `submitted` | The publisher has not decided, or its decision has not arrived. |
| `published` | A publisher direct entry cites the proposal. Final. |
| `not_accepted` | A publisher `heads` entry cites the proposal. Final. |
| `unknown` | This node holds no such proposal. |

A proposal never changes the member's own copy. The record changes on the member only when the publisher's accepting entry arrives.

## Schemas

The publisher's store signs a `schema` entry in the commit that declares or changes a schema, so a schema with no record yet still reaches a receiver. A receiver's store holds only the schemas the history declares.

## Local files

All under `<home>/log-sync/<database id>/`.

| File | Holds |
|---|---|
| `authored.json` | Every entry this node signed, in author order. For a database this node owns it is a cache of the birth and the spool entries, from which a restart rebuilds the history; the spool is what the relay receives. |
| `uploaded.json` | A received database only: how many log entries the relay has acknowledged. |
| `received.json` | The accepted entries of every other stream, in Lamport order, so a restart rebuilds the history without the relay. |
| `proposals.json` | A member's ledger of its proposals, by idempotency key. |

A restart replays `authored.json` and `received.json` together in Lamport order.

These files belong to shared databases. The personal database uses none of them: its positions are rows in the store, and the entries that wait for the relay are in the spool, already signed (`../home-format.md`).

## What is not built

- Member direct writes and leases in the node (the `lease` entry kind and its counting rule are in `mutation_log`; see `write-leases.md`). A grant entry still carries a `cutoffs` field because the signed bytes include it; nothing reads it.

## Files (built)

There is no difference between a shared database and a personal multi-device
database for file blobs. When you share a database, the receiver has the same
database. The file is sealed by that same database's read key, the same way.
The only distinction in the log is that an entry shows it was written by a
different user node and device id (one log per `(node_key, device_id)`).

Direct writes (the publisher's `/v1/write`, and a lease member's direct write)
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
