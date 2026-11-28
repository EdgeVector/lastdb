# Design: one sharing path for personal, share and org (draft)

Date: 2026-11-28. Author: Claude, for Tom. Status: draft. Stage 1 is in #1955.
Related: `signed-history-sharing.md` (shared databases as built), `signed-log-on-local-machinery.md`
and `personal-database-signed-log.md` (the personal database as built), `write-leases.md` (leases),
`relay-protocol.md` (the relay).

## 1. The idea

Every database is the same thing: a store, one signed stream for each device that writes to it,
and grants signed by the owner. Personal, share and org differ only in their grants. Each is a
set of database writes, and permissions decide two things:

- **Who can fetch from or push to a cloud resource.** LastDB translates its grants into
  permissions on opaque resource IDs. ExeMem authenticates each request and checks the
  requested operation against the current permissions for that resource.
- **Whose entries count.** Every node decides that for itself from the signed grants and leases.

| Kind | Grants | Who writes directly | Who proposes |
|---|---|---|---|
| Personal | None. Every device of the owner signs under the one node key | Every device of the owner | Nobody |
| Share | One grant for each person, chosen by the owner | The owner, and `write` members under a live lease | `submit` members, and `write` members with no live lease |
| Org | An owner, and the same grants, set from People's Org preset, for many members | The same | The same |

Org is a share with more members and a preset of roles. It needs no code path of its own. What it
does need beyond a share is in section 6.

### ExeMem resource permissions

ExeMem receives a map of opaque resource IDs. Each resource has two maps keyed by
authenticated public key:

- `fetch` permits the caller to discover and download the resource's stored data.
- `push` permits the caller to append entries or upload data to that resource.

The two permissions are independent. For each operation an exact key wins, including
an explicit `false`. A fetch with no exact match can use the optional `*` default.
All other missing permissions deny access. Every caller, including the database
owner's devices, needs the applicable permission.

The [Cloud API v3 design](cloud-api.md#shape) used these verbs for log and file
transfers. Today the relay exposes [log and blob routes](relay-protocol.md).
The permission names describe what those routes do. LastDB retains `read` and
`write` for local database access.

| LastDB use case | Permissions sent to ExeMem |
|---|---|
| Single-node with cloud backup | One resource. The owner's public key has both `fetch` and `push`. |
| Single-user multi-device | The same resource and permissions. Each device has its own device ID and authenticates under the same public key. |
| Shared or organization | The published and pending resources have different fetch and push maps under the same database ID. |

The [personal example](database-configurations-personal.json) applies to the first
two rows. In the [shared example](database-configurations.json), LastDB uses the
resource beginning with `b733f3be` for published history and `3a2cc6ce` for pending
submissions. The sample IDs and public keys are illustrative. Both documents use
the same [JSON Schema](database-configurations.schema.json). The resource meanings,
device IDs, and use-case labels stay in LastDB. A local-only node has no relay connection.

The owner's key can fetch from and push to both resources. A contributor can fetch
published changes and push to the pending resource. Only the owner's key can fetch
pending submissions. A direct writer can also push to the published resource.
LastDB checks signatures, grants and leases before applying entries. Only the publisher
can sign an accepted proposal or settle it. A push acknowledgement confirms storage.

LastDB sends a complete owner-authorized permission replacement bound to the database
identity and revision. ExeMem applies it atomically. Equal retries are idempotent and
older or conflicting revisions are refused. An omitted resource denies all access.
Only the signer established for the database may replace its permissions or authorize
destructive cleanup. Push permission allows appending new data. Appending cannot
overwrite existing history, grant permissions, or erase data. LastDB retains the
encryption keys on revocation.

ExeMem checks fetch permission for discovery, listing, pagination, snapshots, segments
and blobs, binding every cursor and object to its original resource. Files in the
pending resource stay private, even if a different resource holds identical content.
Each log has an independent position. A published snapshot can restore a reader from
published dependencies alone. New relay requests use current permissions. Existing
object-store URLs can live for 15 minutes. Revoking a new transfer made with such a
URL requires checking permission at the transfer boundary.

This is the target relay contract. Today the node takes `grant`, `revoke` and
`lease_length` actions and the relay still interprets LastDB roles. Cutover requires
LastDB to emit signed permission replacements and ExeMem to check them on every data
path, including requests that previously used database-wide grants. A member must
be able to restore from published data while pending data stays private.

## 2. Trust

| Party | Trusted with | Not trusted with |
|---|---|---|
| ExeMem | Authenticates the caller and enforces fetch and push permissions on the requested resource | Record acceptance, moderation and lease enforcement belong to LastDB |
| Node | Deciding what counts, by `AcceptEntry` over the signed grants and leases | — |
| Encryption | Keeping content from anyone who should not read it, including proposals from other members | — |

Two keys seal content:

- **The database read key** seals every entry that counts. Every reader holds it.
- **The owner's node key** seals every proposal (`cloud-api.md`, "Proposals are sealed to the
  owner"). Only the owner's devices open it, so no member reads a proposal before the owner
  decides it.

## 3. One path for every database

These are the personal database's mechanisms as built. Every database would use them.

1. **Write.** The store validates the write and, in the same transaction, makes it the next entry
   of this device's stream, sealed and signed, in the spool. Nothing commits without its entry.
2. **Send.** The sender reads the spool past the acknowledged position, sends the entries and
   their files, writes the head row of its own stream, and retires them.
3. **Receive.** For each stream this node may read, it reads on from the stream's head row. It
   checks each entry with `AcceptEntry` against the database's grants and leases. It applies an
   entry that counts with the stamps the store keeps for each part of a record (fields, file,
   inline file), and writes the head row in the same transaction.
4. **Moderate.** On the owner's devices, a received proposal is opened with the owner key and
   decided. An acceptance publishes a self-contained signed change through step 1. The
   publisher settles the private pending entry after the published change is durable.
   A refusal changes no published record.
5. **Snapshot and reclaim.** Each database freezes a snapshot of its store, names it in a signed
   entry, and asks the relay to drop what the snapshot covers.

Each signed snapshot identifies covered streams by writer key and device ID. Its publisher's key
is the default. Two different writers can use the same device ID and retain independent sequence
numbers, hashes and replay positions. An owner-only snapshot keeps its original signing bytes.
Restore binds each stored head to its signed writer, device, sequence, hash and order. A cleanup
request must account for all writers' streams before the relay can release any files.

A personal database is this path with no grants: `AcceptEntry` counts only the owner's key.

## 4. What changes for shared databases

| Today (shared) | Unified |
|---|---|
| `authored.json`, `uploaded.json`, `received.json` under `log-sync/<id>/` | The spool, and one head row per stream in the store |
| The whole history in memory, replayed at each restart | Records, stamps and head rows in the store. A restart replays nothing |
| The store commits, then the node signs. A crash in between leaves a record with no entry | Signed in the commit. No window |
| The whole record is the latest entry's | The latest stamp wins for each part of a record, the same rule as personal |
| Creator worked out from the history | `created_by` kept in the store beside the record, set by the first accepted write |
| No snapshot, and the relay keeps every entry | Snapshot and reclaim, so the relay holds about what the store holds |
| Files refused | Files, through the spool as in personal |

LastDB keeps signed grants, leases, proposals and their statuses. A shared write carries the
personal payload. A published entry cites the public birth and any public grant or lease it
relies on. A publisher can retain the reference to the private proposal it decided as an
identifier, outside the dependencies a reader must fetch. A proposal names the stamp of the
record it expects. No shared database is in use, so there is no migration (Tom, 2026-11-28).

The full history goes away. The node keeps, as signed-log rows in the store: the birth, every
grant, every lease, each undecided proposal, each decision, the direct entries under a lease that
is not closed, and the latest `relays` and `heads`. A revoke still works, because a revoked
member's later entries do not count.

A closed lease takes nothing back. A member's node signs a direct entry only while its lease is
live, and a node that delivers its entries before the lease closes has every one of them count.
An entry the publisher had not received when it closed the lease counts nowhere it arrives
later; its writer's node proposes it again. Until the owner decides, only that node shows the
value (Tom, 2026-11-28).

## 5. Moderation

Members do not all write directly. Moderation is a role, not a second path:

| Role | Its stream holds | Counts on every node |
|---|---|---|
| `read` | Nothing | — |
| `submit` | Proposals | Only the owner's accepting entry |
| `write` | Direct entries under a live lease, proposals otherwise | Its direct entries under the lease, and the owner's accepting entries |

LastDB puts authorized direct writes and publisher-signed accepted proposals in the
published resource. Members have fetch permission there. Only the owner's key can fetch from
the pending resource. A receiving device consumes the streams ExeMem serves it and
verifies the database identity, signer, hash chain, grants and leases as applicable.

The current node waits for every hash cited in `seen_heads`. Before LastDB restricts the
pending resource, a published decision must replay from published dependencies alone. A reference
to a private proposal can identify it to the publisher without becoming a dependency
for a reader. A writer that can both propose and write directly must use independent
private and published positions so a hidden entry cannot leave a gap in the published
chain. The same rules apply during fresh restore and after cleanup.

### Who checks a member's direct write

| Layer | Checked by | What it holds |
|---|---|---|
| Who may write | The owner's signed grant (`write`) | Only members the owner granted |
| Until when | The lease, on every node | A revoke or role change takes effect when the lease ends, with no emergency revoke |
| Shape | The node that writes and every node that applies | The schema, its keys, the record size limit |
| What it may say | The app on the member's node | The owner's rules, when the member runs the same app |
| Changes the owner approves | Proposals | `submit`, and `write` with no live lease |

A direct write is trusted to the member's app (Tom, 2026-11-28). A member who should not carry that
trust gets `submit`.

## 6. What org needs beyond share

1. **Many members.** This already works. A grant is one entry per member, and one lease covers
   every `write` member, so renewing does not grow with the number of members.
2. **An owner, who is the only moderator** (Tom, 2026-11-28). An org has an owner, as every
   database does: the node whose key signed its birth. The owner's devices decide every
   proposal, as in a share. Proposals wait while every owner device is offline, so an org's
   owner should keep one device that is usually on. Permissions can widen later. One way, if
   it is needed: a `moderate` role the owner grants to a few members, with a proposal sealed to
   the owner and to each moderator (one content key, wrapped for each), and `AcceptEntry`
   counting a decision signed by a current moderator. That changes the entry format and `AcceptEntry`, so it would be a stage of
   its own.
3. **Removing a member.** LastDB sends revised fetch and push permissions for every affected resource.
   ExeMem enforces those permissions for subsequent requests by that identity. When public
   fetching is enabled, an explicit fetch denial overrides the default. LastDB retains the read key. A former member keeps the data it already downloaded (Tom, 2026-11-28).
4. **Groups.** Not needed. People's preset sets a role on each member's grant in LastDB.
   ExeMem receives the resulting fetch and push permissions.

## 7. Stages

Each stage is one PR, built and proved in CI (`shared_database_proof.py`,
`personal_database_proof.py`, the lease proofs and the signed-history DEV proofs). A stage that
changes the home copies records into a fresh home and updates `../home-format.md` in the same PR.

1. Proposals sealed to the owner. In #1955.
2. Shared writes through the spool and head rows. Removes `authored.json`, `uploaded.json`,
   `received.json` and the in-memory history. Four PRs:
   1. Store support: signed-log rows, entries that are not record writes, a note on a signed
      write, and a read of a record's winning stamp. No change in behaviour.
   2. `mutation_log`: the lease and grant counting rules as functions the node and the history
      both call.
   3. The personal sync engine over any store. No change in behaviour.
   4. The switch: shared stores capture into their own spool and sync through that engine; the
      old shared path is deleted. The shared store uses the personal code, its spool limit
      included.
3. `created_by` the same on every node. The per-part apply rule comes with 2.4.
4. Snapshot and reclaim for shared databases.
5. Files in shared databases. Done in #1956.

The relay permission cutover binds the two log positions and their blobs to separate
resource IDs. LastDB installs the permission map before exposing either ID. Enable
member fetches once a fresh member can restore from the published resource alone and
the previous database-wide lookup cannot serve private bytes.

Moderators other than the owner are not a stage now (6.2).
