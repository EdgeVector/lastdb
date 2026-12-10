# Design: one sharing path for personal, share and org

Date: 2026-11-28, updated 2026-11-30. Author: Claude, for Tom. Status: accepted; every stage of section 7 is built. What comes next is `one-database-type.md`.
Related: `shared-databases.md` (shared databases as built), `signed-log-on-local-machinery.md`
and `personal-database-signed-log.md` (the personal database as built), `relay-protocol.md`
(the relay). Write leases are retired (design `design-lastdb-cloud-definitive`,
decision D9). Tom, 2026-12-03: direct versus proposal writes are decided by grants
only (`write` = direct on own stream, `submit` = proposal); no birth policy, no
database kinds.

## 1. The idea

Every database is the same thing: a store, one signed stream for each device that writes to it,
and grants signed by the owner. Personal, share and org differ only in their grants. Each is a
set of database writes, and permissions decide two things:

- **Who reads the database.** The relay serves its streams to the readers the grants name, and
  the read key opens what counts.
- **Whose entries count.** Every node decides that for itself from the signed grants.

| Kind | Grants | Who writes directly | Who proposes |
|---|---|---|---|
| Personal | None. Every device of the owner signs under the one node key | Every device of the owner | Nobody |
| Share | One grant for each person, chosen by the owner | The owner, and any member holding `write` | `submit` members |
| Org | An owner, and the same grants, set from People's Org preset, for many members | The owner and `write` members | `submit` members |

Org is a share with more members and a preset of roles. It needs no code path of its own: Org
writers get `write` grants; proposal-only Share members get `submit`. What it does need beyond a
share is in section 6.

## 2. Trust

| Party | Trusted with | Not trusted with |
|---|---|---|
| Relay | Routing: who may deposit on a stream, and who may read the database | What counts. It cannot forge, change or count an entry. At worst it withholds |
| Node | Deciding what counts, by `AcceptEntry` over the signed grants | — |
| Encryption | Keeping content from anyone who should not read it, including proposals from other members | — |

Two keys seal content:

- **The database read key** seals every entry that counts. Every reader holds it.
- **The owner's node key** seals every proposal (`cloud-api.md`, "Proposals are sealed to the
  owner"). Only the owner's devices open it, so no member reads a proposal before the owner
  decides it.

## 3. One path for every database

**Rule (Tom, 2026-11-29): every database runs the personal database's code.** A shared or org
database has no sync, storage, snapshot or cleanup path of its own. Where the personal code assumes
a single writer key, that check is widened in place; it is never copied into a second path.

These are the personal database's mechanisms as built. Every database uses them.

1. **Write.** The store validates the write and, in the same transaction, makes it the next entry
   of this device's stream, sealed and signed, in the spool. Nothing commits without its entry.
2. **Send.** The sender reads the spool past the acknowledged position, sends the entries and
   their files, writes the head row of its own stream, and retires them.
3. **Receive.** For each stream this node may read, it reads on from the stream's head row. It
   checks each entry with `AcceptEntry` against the database's grants. It applies an
   entry that counts with the stamps the store keeps for each part of a record (fields, file,
   inline file), and writes the head row in the same transaction.
4. **Moderate.** On the owner's devices, a received proposal is opened with the owner key and
   decided. An accepted proposal is written through step 1 as a direct entry that cites it. A
   declined one gets a `heads` entry that cites it, also through step 1.
5. **Snapshot and cleanup.** The owner's node freezes a snapshot of its store, uploads it, and
   names it in a signed entry. The snapshot covers every stream it names. In a shared database
   that is every stream: the owner's devices and every member's.

**Cleanup is only a new snapshot (Tom, 2026-11-29; decisions C1 and C2 of 2026-11-02).** When the
relay accepts a new snapshot, it deletes:

- the previous snapshot;
- every entry the new snapshot covers, on every stream it names, whoever signed it;
- the files those entries own, unless the new snapshot names them.

The birth entry is never deleted. There is no other cloud deletion logic. The relay never asks
whether a reader still needs an entry or a file. Devices never delete cloud objects. A file goes
with the snapshot or log entry that owns it.

A reader that is behind the oldest kept entry restores from the latest snapshot, then reads on from
the snapshot's positions. This is the same for a new owner device and a new member. A device that
already wrote takes the snapshot in the same home and keeps its own stream: it catches up when the
node starts, before it serves (`catch-up-at-startup.md`).

There is one snapshot per database, from the owner, for owner devices and members alike
(`decision-2026-11-29-unified-sharing-stage-3-4-choices`). Proposals in it stay sealed to the
owner's node key, so members cannot open them.

Grant, `heads` and `relays` entries are covered and deleted like any other entry: the snapshot holds
them as signed-log rows. The relay keeps who may deposit and who may read apart from the entries,
so deleting a covered grant entry does not change admission.

Each signed snapshot identifies covered streams by writer key and device ID. Its publisher's key
is the default. Two different writers can use the same device ID and retain independent sequence
numbers, hashes and replay positions. An owner-only snapshot keeps its original signing bytes.
Restore binds each stored head to its signed writer, device, sequence, hash and order.

A personal database is this path with no grants: `AcceptEntry` counts only the owner's key.

## 4. What changes for shared databases

| Today (shared) | Unified |
|---|---|
| `authored.json`, `uploaded.json`, `received.json` under `log-sync/<id>/` | The spool, and one head row per stream in the store |
| The whole history in memory, replayed at each restart | Records, stamps and head rows in the store. A restart replays nothing |
| The store commits, then the node signs. A crash in between leaves a record with no entry | Signed in the commit. No window |
| The whole record is the latest entry's | The latest stamp wins for each part of a record, the same rule as personal |
| Creator worked out from the history | `created_by` kept in the store beside the record, set by the first accepted write |
| No snapshot, and the relay keeps every entry | The owner's snapshot, and the personal cleanup on accept, so the relay holds about what the store holds |
| The relay trims only streams signed by the publisher's key | A snapshot covers every stream it names, whoever signed it |
| Files refused | Files, through the spool as in personal |

The personal code changes in only these places, each a widened check, not a new path:

- **Snapshot coverage:** the relay accepts snapshot positions on any stream the snapshot names, not
  only the publisher's, and deletes the covered shared entry kinds (grant, `heads`, `relays`,
  member proposals).
- **Admission:** it survives the deletion of covered grant entries.
- **Restore:** a member can restore from the owner's snapshot.
- **Senders:** a member's spool holds only proposals.

What stays the same: the wire format of an entry, `AcceptEntry`, grants, proposals and
their statuses, the relay API, and the app API. What an entry holds changes: a shared write
carries the personal payload, cites only the entries the store keeps (birth, the grant
it relies on, the proposal it decides), and a proposal names the stamp of the record it expects,
not an entry hash. No shared database is in use, so there is no migration (Tom, 2026-11-28).

The full history goes away. The node keeps, as signed-log rows in the store: the birth, every
grant, each undecided proposal, each decision, and the latest `relays` and `heads`. Grants only add:
a member's access ends only when its grant's `until_ms` passes.

## 5. Moderation

A member with `submit` never writes directly: its changes are proposals. A member with `write` writes
directly on its own stream. Moderation is a role, not a second path:

| Role | Its stream holds | Counts on every node |
|---|---|---|
| `read` | Nothing | — |
| `submit` | Proposals | Only the owner's accepting entry |
| `write` | Direct writes, citing its grant | Every node that holds the grant applies them |

Every reader receives every stream, because the owner's decision on a proposal cites the
proposal, and a node holds an entry until it has every entry it cites. A proposal is sealed to
the owner, so other members learn only that it exists, when, and its size.

Hiding a proposal stream from other members entirely was tried in #1955 and dropped (Tom,
2026-11-28): members then stall on the owner's decision. It would need nodes to accept an owner
entry that cites a proposal they cannot hold, on the owner's signature alone. That is a change to
`AcceptEntry`, and is not planned.

A `submit` member's change counts only once the owner's node accepts its proposal, so a grant that ends
takes effect at the owner's next decision.

## 6. What org needs beyond share

1. **Many members.** This already works. A grant is one entry per member.
2. **An owner, who is the only moderator** (Tom, 2026-11-28). An org has an owner, as every
   database does: the node whose key signed its birth. The owner's devices decide every
   proposal, as in a share. Proposals wait while every owner device is offline, so an org's
   owner should keep one device that is usually on. Permissions can widen later. One way, if
   it is needed: a `moderate` role the owner grants to a few members, with a proposal sealed to
   the owner and to each moderator (one content key, wrapped for each), and `AcceptEntry`
   counting a decision signed by a current moderator. That changes the entry format and `AcceptEntry`, so it would be a stage of
   its own.
3. **Removing a member.** There is no revoke (Tom, 2026-11-28). Every grant has a grant end
   (`until_ms`) at most one period ahead, and owner devices renew it while its renew-until is
   ahead. Removing a member sets renew-until to now: renewal stops, and access ends at the
   current grant end; a later grant can only add. LastDB Cloud refuses every new read and write by that
   identity after the end, including publisher-stream reads and blob requests. A former member
   keeps the data it already downloaded.
4. **Groups.** Not needed. People's preset sets a role on each member's grant, and the node and
   relay see only the grants.

## 7. Stages

Each stage is one PR, built and proved in CI (`shared_database_proof.py`,
`personal_database_proof.py` and the other jobs of `log-sync-proofs.yml`). A stage that
changes the home copies records into a fresh home and updates `../home-format.md` in the same PR.

1. Proposals sealed to the owner. In #1955.
2. Shared writes through the spool and head rows. Removes `authored.json`, `uploaded.json`,
   `received.json` and the in-memory history. Done: the switch (2.4) moved owner devices and
   members onto the engine and deleted the old shared path. Four PRs:
   1. Store support: signed-log rows, entries that are not record writes, a note on a signed
      write, and a read of a record's winning stamp. No change in behaviour. Done: it landed
      in #1967 (the work of #1958), and #1978 removed the lease rows and lease text.
   2. `mutation_log`: the grant counting rules as functions the node and the history
      both call. Done in #1964.
   3. The personal sync engine over any store. No change in behaviour. Done in #1988.
   4. The switch. Done in #1990 (the owner's store keeps its signed-log rows) and #1994 (owner
      devices and members run that engine; the old shared path is deleted). No shared database
      was in use, so the old and new paths never ran side by side. The shared store uses the
      personal code, its spool limit included.
3. `created_by` the same on every node. Done in #1989: the first write since the last delete,
   kept in a `signed-replay-created` row (see `home-format.md`).
4. Snapshot and cleanup for shared databases, as in section 3, step 5:
   - the reference relay (#1991) and LastDB Cloud (lastdb-infra #1035, #1036) accept a snapshot that
     covers every named stream. Done;
   - the owner publishes the one snapshot, from its own snapshot device, and the owner's turn
     runs the personal sweep after it. Done;
   - a new owner device and a new member restore from it, and so does a device that reads
     behind what the relay kept (HTTP 410). Done. The snapshot stream is named from the birth
     device and the database id, so a member, which holds the birth, finds it too;
   - a device that already signed entries on its own stream (an owner device that wrote, a
     member that proposed, a second personal device) takes the snapshot in the same home and
     keeps its own stream. Done: `catch-up-at-startup.md` is the design and its section 9 the
     status. One process for the personal database, an owned shared database and a received
     one: the catch-up runs when the node starts, and a running node that reads behind
     restarts in place.
5. Files in shared databases. Done in #1956.
6. One copy of the rules. Done: with every database on the engine, the old model of a database
   in `mutation_log` (`VerifiedHistory`: every entry and every record winner in memory) had no
   caller in the node. It is deleted, with the three proof crates built on it
   (`signed_history_dev`, `signed_history_client`, `signed_history_relay_e2e`). What counts is
   decided in one place: `mutation_log::evaluate` and the grant book, called by the node's
   engine. The relay checks a real node cannot make (a forged entry, a grant with no end, a
   call from a key with no grant, the trim across a relay restart) are `relay_probe`: raw signed
   entries built with the same wire code, and no model. `relay_probe/README.md` lists where
   each retired proof step is proven now.

Moderators other than the owner are not a stage now (6.2).
