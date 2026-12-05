# Design: get back a received database's read key after a home is lost

Date: 2026-12-04. Author: Claude, for Tom. Status: proposed. Nothing here is built.

Related: `one-database-type.md` (section 8.4 "Restore by id", section 9 "Not known yet"),
`../home-format.md` ("Restore by id"), `relay-protocol.md`.

The findings are from a read of `main` at `65a144c`. They were read, not run.

## 1. The problem

A node that loses its home rebuilds it with `lastdb backup restore --recovery-phrase-stdin`. The
phrase gives the node key. From the node key and an id, the node derives the read key of every
database it made, so those come back from the phrase alone (step 8.4).

A database that another node shared with this one is different. Its read key came in the link
(`share_link::OpenedLink.content_key`). The node keeps it in one place: the registry row
`ReadKey::Given { key, owner, link }` in `databases/registry.json` (`host/owned/store.rs`,
`register_link`). Nothing on the relay holds it. When the home is gone, the key is gone, and a
restore that names the id ends with `the relay holds no database <id> for this recovery phrase`
(`log_sync/personal/restore.rs`, `none_held`).

The grant is not lost. Grants are signed entries in the owner's log, and they name the member's
node key (or `any`). The restored node has the same node key, so the relay still lets it read.
Only the key that opens what it reads is missing. Today the only way back is to ask the owner for
a new link.

## 2. What a fix must keep

- **One database type.** A restore runs the same steps for every database, as in 8.4. The only
  difference between a database this node made and one it received is where its read key comes
  from, which is data on its registry row.
- **The cloud matches the local store** (`AGENTS.md`). Anything stored on the relay is named in
  an entry or a snapshot manifest. No new kind of object on the relay.
- **No change to the signed format** unless nothing else works. A change there touches every
  node, the relay and the deploy checker.
- **The phrase stays the only input.** Recovery must not need the owner to be online or to act.
- **The relay never sees a read key**, sealed or not, outside what it already stores sealed.

## 3. Options

### A. Keep the links in the personal database (recommended)

When a node accepts a link, it also writes one record into its own personal (default) database:
the database id as the key, and the link token and the local name as fields. The link token is
everything a fresh accept needs (owner, publisher device, environment, scope, read key).

The personal database is already restored from the phrase alone, with its snapshot and tail.
So after the default database is restored, the restore reads those records and accepts each link
again into the new home, then restores each received database the same way it restores any other.

Why this one:

- No new mechanism. The record rides the personal database's log, snapshot, trim and reclaim. It
  is sealed by the personal database's read key, which only the phrase derives.
- No signed-format change, no relay change.
- It works for every grant, including `any` grants, which name no member key.
- The personal database is never shared (step 8.3), so the record is never sent to another node.
- A second device of the same owner that joins the personal database by id receives the records
  too. That is a choice for Tom (section 5, question 3), not a side effect to ship by accident.

What it needs:

- A schema that belongs to the node, not to an app, in the personal database. Apps must not read
  or write it, including an app whose grant is `"*"` (`host/app_grants.rs`, `SchemaGrant::All`).
  Today there is no reserved schema name, so the app socket needs one rule: it never serves this
  schema, whatever the grant says. The owner socket reads it only through the restore path.
- One record per received database: under the 64 KiB record cap (a link is at most 2,048 bytes,
  `share_link::MAX_TOKEN`).

### B. The owner seals the read key to the member in the grant

The grant entry carries the read key sealed to the member's node key. A restored node finds its
grants and opens the key with its own secret.

Not recommended now. It changes the signed grant format (the relay, the deploy checker's grant
union and `relay_probe` read it). It does nothing for `any` grants. The restored node also needs
a way to find every database that granted it something, and the relay has no such listing: a new
relay index. It is the better base for key rotation later, if rotation is ever wanted.

### C. A hidden keyring database

The node makes a second derived database, beside the personal one, that holds only the links. It
is restored from the phrase like the personal database.

Not recommended. It is option A with an extra database that apps and `lastdb status` must not
show, which is a special case of the kind the unification removed.

### D. Do nothing in code

Keep today's behaviour and tell the user to ask the owner for a new link. The refusal in
`restore.rs` already says so. This is the fallback if Tom does not want the key in the personal
database.

## 4. Option A in detail

### 4.1 At accept

`POST /api/databases/accept` (`exec/database_owned.rs`, `accept`) registers the row and opens the
database as it does now. The app socket's `accept` action (`exec/app_api/databases.rs`) ends in
the same owner call, so People's accept is covered too. Then it writes the link record into the personal database through the
same internal write the node uses for its own records. If that write fails, the accept still
succeeds and the node logs a warning; the next start writes it (4.2). The accept reply gains no
field.

### 4.2 At startup

For each registry row with `ReadKey::Given` that has no link record, the node writes one. That
covers databases accepted before this change, and a home copied in step 8.6. The startup step
reads the records once and writes only what is missing, so a normal start writes nothing.

### 4.3 When a received database leaves the home

There is no call today that removes a received database from a home. When one is added, it
deletes the record in the same step. Until then a record can only be added or replaced.

### 4.4 At restore

`restore_databases` (`log_sync/personal/restore.rs`) gets a second pass. The first pass is today's
call: the default database and every `--database` id this node derives. Then:

1. Read the link records from the restored default store.
2. For each record (all of them, or only the `--database` ids named; section 5, question 1),
   open the link with `share_link::open`.
3. Install the newest snapshot of that database. `install_newest_snapshot` takes the publisher
   from the link instead of this node's key, and checks the birth against that owner, as
   `member_birth::fetch` already does for a join.
4. Register the row as `ReadKey::Given { key, owner, link }`, with the name from the record,
   through the same function as `register_link`.
5. Boot the staged home again and run `restore_one` for those databases, as for any other.

A received database whose relay refuses the read (the grant ran out, or the relay cannot be
reached) does not stop the restore. It is registered and waits, as a joined database waits today
(`log_sync/waiting.rs`, `Table::wait`), and the report says why (section 5, question 2).

The report keeps its shape. Each received database is one more item of `databases`, with the same
fields.

### 4.5 What does not come back

- Proposals that were in the old home's spool and never reached the relay. That is the same for
  every database today.
- The status of proposals the old home sent. The restored home signs on a new device stream, so
  the write-status call answers `unknown` for them. The owner still decides them.
- Alternate keys the old home declared on a received database. They are a local sidecar by
  design (Tom, 2026-11-28), as on every database.

## 5. Questions for Tom

1. **Which received databases does a restore bring back?** Recommended: all of them, because a
   lost home should come back whole. The other choice is only the ids named with `--database`.
2. **What does a restore do with a received database the relay will not let it read?**
   Recommended: register it as waiting and finish the restore, so a short relay outage or an
   expired grant does not block the rest of the home. The other choice is to fail the restore.
3. **Should another device of the same owner pick up received databases from the records?**
   Recommended: not in this change. The records travel to that device anyway, because the
   personal database syncs, but nothing reads them outside a restore. Using them there is a later
   change, if wanted.

## 6. Plan

| Step | What | Proof |
|---|---|---|
| 1 | The node-owned schema in the personal database, and the app socket rule that never serves it | An app with a `"*"` grant cannot list, read or write it |
| 2 | Write the record at accept, and at startup for rows that have none | A member accepts a link; its personal database holds one record for it; a restart writes nothing new |
| 3 | The restore's second pass (4.4) | A member accepts a link and reads; its home is deleted; a restore from the phrase alone brings the received database back; it reads the owner's records and writes through the one write call |
| 4 | Documents: `../home-format.md` ("Restore by id"), `one-database-type.md` section 9, the comment at the top of `restore.rs` | Read in review |

The proofs are CI product operations on fresh homes with a synthetic seed and the reference
relay, as the other steps of `shared_database_proof.py` and `personal_database_proof.py` are.
Steps 1 to 3 can be one pull request. Step 1 alone is small enough to merge first if review
prefers.

Step 8.6 (the copy of the primary home) does not wait on this. Step 4.2 writes the records into
the new home at its first start after this change merges.
