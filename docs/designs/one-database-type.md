# Design and plan: one database type, one grant contract

Date: 2026-11-30. Author: Claude, for Tom. Status: approved by Tom on 2026-11-30, with the
answers of section 7. Section 8 holds the status of each step.

Related: `unified-sharing.md` (every database runs the personal database's code),
`catch-up-at-startup.md`, `shared-databases.md`, `relay-protocol.md`, `cloud-api.md`,
`../home-format.md`. Decision record: `decision-2026-11-30-lastdb-full-unification-of-database-types`.
Rule record: `preference-lastdb-all-databases-same-behaviour-same-code`.

The findings are from a read of `main` at `9162790e7`. They were read, not run.

## 1. The rule

Tom, 2026-11-30:

- "All the database types should be unified."
- "It's just permissions and grants based on the node that wrote the log."
- "Make it so the local lastdb node is also agnostic to the three different sharing types, but
  instead just has different rules based on the ... node based writer grants."
- "A single unified grant contract across the entire system ... and then we can have the people
  app set it."

Tom, 2026-12-03: direct versus proposal writes are decided by grants only (`write` = direct on
own stream, `submit` = proposal); no birth policy, no database kinds.

So:

1. **There is one type of database.** The personal database, a shared database this node owns,
   and a shared database it received are the same thing in code: one holder, one open function,
   one layout, one set of routes and commands, one sync turn.
2. **The node does not know the kind.** What this node may do in a database is worked out from
   the database's birth and its grants. Nothing is decided by which table a store sits in.
3. **There is one grant contract.** The node, the reference relay, ExeMem and People use one
   definition of a grant. People sets grants. `write` publishes direct entries on the member's
   stream; `submit` sends proposals; `read` / `any` are read only.

## 2. Where main stands

**Already one.** The sync engine: one `SyncDatabase`, one turn (`engine::turn_of`), one spool,
one snapshot and cleanup, one catch-up flow. The relay is already agnostic: it looks only at the
birth owner and the grant role of the calling node key (`reference_relay/src/gate.rs`).

**Still three.** Everything around the engine:

| What | Personal | Shared, owned | Shared, received |
|---|---|---|---|
| Holder in the node | One table, `Host.databases` (since #2032; it was `Host.db`) | The same table (it was `owned::Tables`) | The same table (it was `Host.received`) |
| Opened | At boot, by the one open `databases::open` (since #2032) | The same | The same (it was on first use) |
| Folder | `data/` | `databases/<id>/data` | `received-databases/<id>/replica` |
| Registry | A special owner row in `databases/registry.json` | A row in `databases/registry.json` | A separate registry with the link material, at most 32 |
| Store key | From the node seed | From the seed and the id; doubles as the read key | The link key |
| Author | One `DatabaseAuthor`, in the author table (since #2030) | The same | The same; it signs no record write, because the node is not the owner |
| Whose entries count | The grant book, which is empty (since #2029; it was hard-coded "owner only") | The grant book | The grant book |
| Sync turn | One turn, `log_sync/personal/turn.rs` (since step 6; it was `personal::turn`) | The same (it was `owned_turn`) | The same (it was `member_turn`) |
| Node status, admin routes, jobs | Yes | No | No |
| Restore from the recovery phrase | Yes | No | No |
| Sharing (grants, links) | Refused: "not shareable" | Yes | — |

The code picks between these with seven selectors: `Role`, `Place`, `GrantSource`,
`ResolvedStore`, `Selection`, `app_api::Place` and `Kind`. Each hard-codes from the kind
something the grant rules can already compute.

**A fourth kind, removed.** An owned database of `Kind::Personal` was local only: no author, no
signed log, never synced. Nothing but `lastdb database create --private` and one record script
made one, so it is removed (section 7, question B): a create makes one kind of database, and a
registry row of the local-only kind is refused. The word `personal` stays in the registry file
on the row of the default database until step 8; nothing reads it to choose a step.

**Nothing is forced by the kind.** Every real difference found reduces to one of two questions:
is this node's key the key that signed the birth, and what role does the grant book give this
node's key.

## 3. Permissions in place of kinds

For each database the node derives three things, each time it needs them:

| Derived | From | It decides |
|---|---|---|
| `owner`: this node's key is the birth's owner key | The birth row in the store | Writing records directly, deciding proposals and keeping the inbox, publishing the snapshot, running cleanup, making grants and links |
| `role`: what the grant book gives this node's key now | `GrantBook::role_of` (the owner gets `write`) | Reading; proposing (`submit`); direct member publish (`write`) |
| Streams to read: the owner's streams and every submit/write member's | `GrantBook::proposers` | The receive step. With no grants this is the owner's streams, which is the personal case |

These replace every one of the seven selectors.

Three facts the read confirmed, which shape the rest:

- **Grants are per node key, not per device.** Every device of one node key holds the same
  permissions. The device appears only as the name of a stream.
- **No grant confers direct writing.** Only the birth owner's key signs entries that count.
  `write` means "may propose a change to any record". This is decision D9 and it does not change.
- **A personal database is a database with an empty grant book.** It needs no code of its own:
  the same rules, applied to no grants, count only the owner's key.

## 4. One database type in the node

| Today | Unified |
|---|---|
| Three holders | One table, `id → database`. The personal database is an entry in it |
| Three open functions, at three moments | One `open(entry)`, at startup, for every database |
| Three authors | One author. It signs a direct entry only when `owner` is true; otherwise the node proposes |
| Personal on "owner only"; no birth row in its store | Every store keeps its birth row and runs the grant rules. The personal book is empty |
| Three turn functions in a fixed order, each with its own error policy | One loop over the table, one policy |
| Status, admin routes and jobs act on the personal store | They act on a database by id, or on every database |
| Three selectors in the routes; some routes exist for one kind | One selector: an id resolves to a database. A refusal comes from a permission ("this node may not write directly here: propose") |
| "Not shareable" for the personal database | It has no grants. Nothing in the node forbids one (section 7, question C) |
| Restore from the recovery phrase for personal only | Restore of a database by id |
| Three folders, two registries, three key derivations | One folder shape, one registry, one key derivation (section 6) |

An app that names no database still reaches the personal database. That is a default id, which
is data, and not a kind.

## 4a. A database shared with you is a database like any other (the design of steps 7 and 8)

Tom, 2026-11-30: "Why would a database shared with you refuse writes? ... You should still be
able to write because your own database knows the grant rules for that database ... It knows who
you are, so it just follows the same grant rules." "Why would received databases have their own
registry or own folder?" "Received databases are just like any other databases. You just follow
the grant rules, and you are not the owner. Your key doesn't match the owner's key."

And: "You don't have to say, 'If your key is the owner's key, you write directly.' The owner is a
grant too ... It should just check the grant thing every single time ... It should follow the
exact same line of code."

That is the rule. On a node, a database is a database. The node holds its birth and its grants and
knows its own key. For everything it wants to do, it asks one function what its key may do in
that database (`mutation_log::admit`), and does what the answer allows. Nothing else differs.

**The owner is not a special case in the node's code.** The birth is the first grant: it gives
the key that signed it every permission, the way a later grant gives a member some of them. The
one function reads the birth and the grants together and answers for any key. So:

- no line of the node compares its key with the owner's key to choose a path. That comparison
  lives in one place, inside the function, where the birth is read as the owner's grant;
- the owner's node and a member's node run the same lines. They get different answers because
  they hold different permissions;
- the signed format does not change. The birth already names the owner; it does not need to be
  rewritten as a grant entry.

| Permission | Who holds it today |
|---|---|
| Read | The birth's key; any key with a grant |
| Propose | A key with `submit` or `write` |
| Attach a file to a proposal | A key with `write` |
| Write directly, decide proposals, publish the snapshot, run cleanup, make grants | The birth's key |

Inside the node this is true since steps 1 to 5. Two places still treat a database you received
as a different thing: the calls an app makes, and the files on disk.

### One write call (step 7)

**Today.** There are two calls. The plain write call works only where this node is the owner; on a
database it received it answers 403 "read-only", whatever grant the node holds. An app must use a
second call (`change`, or `submissions`) to make a proposal, and a third to ask what became of it.
Alternate-key lookups and the list of changes are refused for a received database. The list of
databases says `owner` or `reader` from the kind, and names a `kind`. Sharing calls refuse the
default database as "not shareable".

**Unified.** One write call for every database. The node looks at the grants it holds and at its
own key, and does what they allow:

| The function says this node may | What the write call does | What the app is told |
|---|---|---|
| Write directly | Writes the record and signs the entry | `applied` |
| Propose, and the record rule (layer 2) allows this change | Signs a proposal and queues it for a node that may decide it | `pending`, with the proposal's id |
| Propose, and the record rule does not allow it | Nothing is signed or sent | Refused, with the reason (the member-side check of `acceptance-rules.md` section 3a) |
| Neither | Nothing | Refused: no permission to write |

The write call is the same lines for every node: ask what this key may do, then take the first
row that applies. It never asks "am I the owner".

- The one real difference is a permission, not a kind: a write by a key that may write directly
  is applied at once; a write by a key that may only propose is pending until a node that may
  decide it accepts it. A read on the member's own device shows
  the change only after the owner's entry arrives.
- One call asks what became of a pending write: `pending`, `published` or `not_accepted`.
- `change` and `submissions` fold into the write call. They are removed, not kept beside it.
- Reads, alternate-key lookups and the list of changes are served for every database. Why they
  are refused for a received database today is not traced yet (section 9); if a real reason
  exists it must be stated as a permission or a property of the store, not as a kind.
- The list of databases reports, for each one, what this node may do there (owner, or its role
  from the grants). It no longer reports a kind.
- Sharing calls work on any database this node owns, the default one included (decision C).
  People decides what it offers.
- This is a new API version. People follows it in step.

### One list, one folder, one read key (step 8)

**Today.** Three shapes on disk, for no reason that belongs to the databases:

| | The default database | One this node created and shared | One it received |
|---|---|---|---|
| Listed in | A special row of `databases/registry.json` | A row of `databases/registry.json` | A separate registry, at most 32 |
| Folder | `data/` | `databases/<id>/data` | `received-databases/<id>/replica` |
| Key that seals its files on this disk | From this node's secret | From this node's secret and the database's id. It is also the read key members are given | The read key this node was given |

The second and third are one thing seen from two sides: every database has one read key, and a
node holds it because it made it or because it was given it. The default database is the odd one:
its files are not sealed with its own read key.

**Unified.**

- Every database lives at `databases/<id>/data`.
- One registry lists every database. A row holds the id, a name, the relay, and how this node
  holds the read key: derived from this node's secret, or given (with the link it came by).
- Every store is sealed with its database's read key.
- There is one limit on how many databases a node holds, or none. No reason is recorded for 32.
- Files that belong to the node and not to one database (`app-grants.json`, the sockets) move out
  of the default database's folder. `local-file-refs.json` is not one of them: it lists the files
  that the records of one database hold by path, and a snapshot of that database seals them, so
  it stays in the folder of each database and is the same for every database.
- Restore names a database by id. A database whose read key this node can derive from its
  recovery phrase is restored from the phrase alone. One whose read key was given needs that key
  again; how a node gets it back after losing its home is not designed here (section 9).

There is no conversion code. Existing homes move by a one-time manual copy into a fresh home
(Tom, 2026-10-27). For the primary that is one planned copy, scheduled with Tom, after CI proves
the new layout on fresh homes.

## 5. One grant contract

Read at lastdb `9162790e7`, exemem-infra `24a35acb4`, people `4bc4775`.

### 5.1 The one definition

A grant is a signed entry, defined once in `mutation_log` (`GrantBody`):

| Field | Meaning |
|---|---|
| `grantee` | A node key, or `any` (which may hold `read` only) |
| `role` | `read`, `submit` or `write` |
| `until_ms` | The grant end. Required |
| `renew_until_ms` | How long the owner's devices keep renewing it. Optional |

The owner is not a grant: it is the node key that signed the birth. Grants only add. The rules
that read a grant are in the same crate: how grants add up (`GrantState`), what role a node has
now, who may propose, and what the owner may accept (`GrantBook`).

### 5.2 Who uses it

State on 2026-11-30, after lastdb #2012, #2014, #2015, #2021 and #2022, exemem-infra #1049 and #1051, and people #73 and #74. The table of the first read is in the history of this file.

| Layer | Uses the one definition? |
|---|---|
| The node, deciding what counts | Yes |
| The node, deciding whether it may propose on a received database | Yes: it asks `mutation_log::admit` (`Operation::Propose`) with the birth owner and the grant book, before it signs a proposal (`log_sync/proposal.rs`) and before it sends its spool (`log_sync/personal/shared_send.rs`). Nothing beside it decides (#2015) |
| The node's grant book | Yes |
| The reference relay, deciding who may deposit, read and delete | Yes: `mutation_log::admit`, the one admission function, for every operation (#2012). Its own copy is deleted |
| ExeMem, checking a grant's signature | Yes: it builds against LastDB's `mutation_log` |
| ExeMem, adding grants up and deciding who may deposit, read and delete | Yes: it fills a `GrantState` from its stored rows (`GrantState::raise`) and asks `mutation_log::admit` (exemem-infra #1049). Its own admission code and fold are deleted |
| ExeMem's deploy checker | Yes, for every grant case: it reads the admission table and the grant union of `relay_probe` (lastdb #2021) and fails when the probe reports none. Its Python grant proofs are deleted (exemem-infra #1051). **What is left in Python:** the blob immutability, blob reclaim and log segment proofs still build birth, data, bundle and snapshot entries, and the reclaim proof signs one `read` grant as an entry that moves a stream head |
| The node's call that sets a grant (`/v1/x/databases`, action `grant` or `remove_member`) | The one body. `period_ms` is a stated default of the call. The reply and the `grants` listing answer in the request's field names (`until_ms`, `renew_until_ms`) since #2014 |
| People | Yes. It calls the node and reads the reply in the request's names (people #73). A circle link, a direct grant and an app's sharing declaration carry `read`, `submit` or `write`; `viewer`, `commenter` and `album-organizer` are names for `read`, `submit` and `submit` (people #74). It stores no scope |

Both relays decide by the same function. `relay_probe` runs one table against whichever relay it
is pointed at: seven kinds of caller by six operations, each compared with what `admit` says. Its
grant union step (#2021) does the same for grants that add up, end and are renewed.
Every layer names a node key as the subject; none uses a device key.

### 5.3 What is not the grant, but acts like one

- **People's schema scopes.** Removed in people #74 (decision F). A share "for these schemas" was
  not in the signed grant and nothing enforced it. A share is of a whole database.
- **A local gate on received databases.** Removed in #2015. The node refused a member's proposal
  unless the share was registered as a whole database, whatever role the grant gives, and a
  second expiry sat in the registration, always zero for links.
- **`period_ms`.** The length of one grant period is a default of the node's call, not part of
  the signed grant.
- **`publisher` as a role** in one table of `cloud-api.openapi.json`. Nothing implemented it.
  #2014 removed it, and the duplicate grantee type with it.

Different things that only share the name: `app-grants.json` (which local app may use which
schema on this machine), and ExeMem's account, quota and billing rules (cost, not access).

### 5.4 The single contract

- **One definition:** `GrantBody`, and one set of rules over it. One function, in LastDB, answers
  "may this caller do this, given the birth and these grants". The node, the reference relay and
  ExeMem all call it.
- **One way to set it:** People calls the node's one grant call. The request and the reply use
  the same field names. People's presets are names in its own screens for `read`, `submit`,
  `write` and `any read`, and nothing more.
- **Nothing beside it decides access to a database's log.** The local gate of 5.3 goes; the role
  decides.

| Change | Where | Size |
|---|---|---|
| ExeMem keeps its stored rows but fills and reads them through LastDB's rules; its own admission code is deleted | exemem-infra | Small to medium |
| The deploy checker stops encoding grants itself | exemem-infra | Small |
| The node's grant call answers in the request's field names; `period_ms` is a stated default of the call, or removed | lastdb | Small |
| The whole-database gate and the second expiry are replaced by the role from the grant book | lastdb | Small to medium |
| People's presets become names over the four roles | people | Small |
| Schema scopes: dropped, or put into the signed grant (section 7, question F) | people, or lastdb and both relays | Small, or large |
| The `publisher` role is removed from the API document, and the duplicate grantee type with it | lastdb | Small |

## 6. What changes on disk

Steps 1 to 7 of the plan change no file layout. Two rows are added to the personal store, the
two a shared store this node owns already keeps: the signed-log row `share/cited/birth` (the
signed birth entry) and the head row of the birth stream. The first sync turn writes them, in one
transaction, if they are missing (#2029). That is a row write, not a format change.

Since #2029 a snapshot's positions (`through`) do not name the birth stream, for any database.
Every store holds that head row, a sweep never drops the birth, and a sweep counts what the
positions do not cover: with the birth named, the node counted one entry fewer than the relay
keeps. A shared database this node owns had that miscount before.

Step 8 changes the home format:

- every database lives at `databases/<id>/data`, the personal one included;
- one registry holds every database, with a received database's link material in its entry;
- the personal store is sealed with its read key, like every other store;
- node-wide files that sit inside the personal store's folder today (`app-grants.json`, the
  sockets) move out of it to the home. `local-file-refs.json` stays in the folder of each
  database.

There is no conversion code. A home-format change is a one-time manual copy of each existing
home into a fresh home (Tom, 2026-10-27). For the primary that is one planned copy, done once,
at the end.

## 7. Decisions (Tom, 2026-11-30: "I approve them as recommended")

| | Question | Decision |
|---|---|---|
| A | One layout on disk (step 8), which needs a one-time manual copy of the primary's home | Yes. Last, once |
| B | The local-only database (the fourth kind) | The same type with no relay if anything uses it; removed if nothing does. Step 4 found no user (the owner's node holds one database, the default one), so it is removed |
| C | A grant on the personal database | The node allows it. A refusal would be a check on the kind. People decides what it offers |
| D | Received databases opened at startup like every other database | Yes. Step 4 measures the cost and settles the limit of 32 |
| E | A new API version (one selector, `submissions` folded into `change`, `access` from grants, no `kind` in the list); People follows | Yes. No old version is kept alive |
| F | People's shares "for these schemas", which nothing enforces | Dropped from People for now. A share is of a whole database. A per-schema grant would be a design of its own |
| G | The whole-database gate on a member's proposals | Removed. The role alone decides |

## 8. Plan

Nine changes, in order. Each is one change, proven in CI on real nodes with synthetic data, each
job under ten minutes. Every proof runs the same case for a database with no grants, one this
node owns with grants, and one it received, and compares them side by side.

| Step | Change | Size | Proof | Status |
|---|---|---|---|---|
| 1 | **Permissions.** `owner` and `role`, derived from the birth row and the grant book, replace `Role`, `snapshots` and the author's `shared` flag | Small to medium | The personal and shared proofs pass unchanged; no `Role::` is left in `log_sync` | Done (#2025). `SyncDatabase::owner()` and `admits` (a call of `mutation_log::admit`) and `role_in` (`GrantBook::role_of`) are in `log_sync/personal/permission.rs`. The node's status still shows one database, picked by the default id (`Ctx::is_default`), until step 6. `GrantSource` still picks the receive path, until step 2 |
| 2 | **The personal database on the grant rules.** It keeps its birth row and runs with an empty grant book. `verify::check`, `GrantSource::OwnerOnly` and the personal stream listing are deleted | Small to medium | The personal proofs; an entry from a key that is not the owner is refused by the grant rules | Done (#2029, finished in #2030). One receive path (`incoming::receive`) and one check (`verify::check`) for every database; the personal store keeps its birth (`cited::keep_birth`); one rule for a relay that does not hold the database yet (`engine::unborn`). `GrantSource` and `incoming::run_shared` went in #2030, when `catch_up/replace.rs` could call `receive`. Not proven on a real node: the node's own refusal of a foreign entry, because a relay never lists one. The relay refuses the deposit of a key with no grant (`relay_probe`, caller `no_grant`, both relays), and `verify::check` refuses what is left |
| 3 | **One author.** It signs directly only for the owner. `MemberAuthor` is deleted. Every author is in the table. Every write records its writer | Small to medium | A member still cannot write a record directly and can propose; personal records carry their writer | Done (#2030). One `DatabaseAuthor` for every capturing store, in the one table (`database_author::of`). It signs a record write only when `mutation_log::admit` gives this node the owner-only deposit; `MemberAuthor` is deleted; a proposal is signed with the same author's identity. The writer was already recorded on every database by the store (`fill_local_writer`), so the write route's stamp for shared databases was a duplicate and is deleted. Not changed: a home captures its writes only when it has a relay, a spool or is a restore (`host.rs`), so a home with none of these has no author. Lifting that needs a bound on a spool that nothing drains |
| 4 | **One table in the node.** The personal database is an entry. One open, at startup, for every database; one shutdown loop | Medium (about 60 call sites) | Every proof; a request that names the personal database's id answers the same as one that names none; startup time with 32 received databases is reported | Done in part (#2032). One table `id → database` (`lastdb_node/src/host/databases.rs`) holds every open store; `Host.db`, the stores of `owned::Tables` and `Host.received` are deleted. One `open(entry)` opens every database at startup and when a request makes or accepts one; an entry is data (folder, key source, whether the store captures). One shutdown loop. `ResolvedStore`, `Selection::Owner` and the lazy `receiver_store` open are deleted; a request that names no database reaches the table's default id (`personal_database_proof` step 2c). The node prints `lastdbd: opened N databases in M ms`; `shared_database_proof` step 10 registers 32 received databases on one member and prints its start. Second half, first part (#2033): **a database that does not open does not stop the node**, whichever database it is. It stays in the table with the cause; a request to it gets HTTP 503 with the cause; `/api/status` (`databases.unavailable`) and `lastdb status` name it; it runs no sync turn; the others serve; the next start opens it. A request that names no database gets the cause of the default database. The start fails only when the home cannot be used: no identity key, no readable `databases/registry.json`, or another process that holds a store of the home. `shared_database_proof` step 11 runs the case for a received database, a shared database the node owns and the default database and compares them; the format refusals of `record_inline_files.py` now leave the default database unavailable in a node that serves. The registry is one list of rows with a default id in memory (`owned::Tables`; the file is unchanged). The local-only kind is removed (question B): `lastdb database create --private`, the `kind: personal` of a create and the SDK option are gone. Second half, second part (this change): **a join re-launches never.** A device that joins a database the owner swept (an owner device that joins by id, a member that accepts a link) learns the birth from the relay without a store (`member_birth::fetch`), installs the newest snapshot beside the place of the store and marks the move as begun (`catch_up/join.rs`); the one open moves the files in, and the startup step of that database adopts them. The request that joins answers with the database caught up. Between the open of the store and the end of the adopt the node already serves, so the table holds the joined database back (`Table::hold`): a request to it gets the refusal an unavailable database gives (HTTP 503 with the cause, "it takes the newest snapshot") until the snapshot is adopted and the alternate-key lookups are ready; then the node prints `lastdbd: database <id> opens to requests`, and the trail proof requires the `lookups` line before it, as it requires it before a node serves. `proof_catch_up_trail.py::EXPECTED` says `joined`: `replacing > done > lookups`, 0 re-launches, no second open, for the owned and the received database side by side. Two cases still open an empty store and catch up as a running device does, with one re-launch: a join while the relay cannot be reached (read, not run), and **a member that accepts a link before the owner granted it anything**: the relay refuses its reads (HTTP 403), so it cannot learn the birth or see the snapshot at the accept, and the proof grants before the accept. To close that case the store of a received database must open only once the relay lets the node read it (registered, shown as `restoring`, opened by the turn that first reads the birth); that is not built. Left for step 7: the routes still pick by `Place` and `Selection`. Not proven on a real node: an unreadable registry of received databases (the node starts and `databases.registry_error` says why), and `lastdb upgrade` against a build that cannot open the default database (its check reads `/api/db/native-status`, which answers 503 for a default database that is not open, so the upgrade rolls back; that is read, not run) |
| 5 | **One install at catch-up.** One function moves a snapshot in for every database. What `catch-up-at-startup.md` step "one mechanism" leaves different by kind is deleted | Medium | The catch-up proofs print the same phases and the same number of re-launches for each kind | Done. One constructor builds the sync of every database from its table entry and the birth this node holds (`SyncDatabase::of`); `SyncDatabase::personal`, `owned` and `member` are deleted. The key source of the entry gives three values and no step: the key that must have signed the birth, the sealing key, and the stream of the `snapshot` entries. One startup step (`startup.rs::start`) runs for every database in one pass over the table, the default database first; `personal_start`, `owned_start`, `member_start`, the branch of `start_joined` and the three passes are deleted. An open database of the table carries its folder and its key source. The trail the proofs hold every kind to is unchanged: stopped 0 re-launches, running 1, joined 0. **Every join re-launches never** (this change): the store of a database opens only once this node holds its birth. A database this node made holds it from the start; one it joins learns it from the relay. While the relay gives none (no grant yet) or cannot be reached, the database waits in the table with the cause, its store closed; `/api/status` (`databases.waiting`) and `lastdb status` name it; a request to it gets HTTP 503 with the cause; each turn asks again, and the turn that learns the birth installs the newest snapshot and opens the store (`log_sync/waiting.rs`, `Table::wait`). The rule reads no kind: it asks whether the birth is held. `shared_database_proof` 8d (a member that accepts before its grant, after a sweep), 8f2 (a member that accepts while its relay is cut off) and 10 (31 links accepted before their grants) hold it. The limit of 32 received databases now bounds two costs: the stores a start opens, and the relay calls of one turn for databases that wait (one listing of streams each) |
| 6 | **One turn loop.** One loop over the table, one error policy, status for every database, every spool drained before a stop | Medium | The status and upload proofs run on a shared database too; `lastdb status` lists every database | Done. **One turn** (`log_sync/personal/turn.rs`) runs for every open database in one loop over the table (`spawn.rs`), the default database first; `personal::turn`, `owned_turn`, `member_turn` and `spawn/shared_turns.rs` are deleted. **One error policy:** a failed turn of one database does not stop the turns of the others; it is in that database's status (`cloud_sync.databases.<id>.last_turn_error`, and its upload or download error when the engine knows the side); the loop then waits its full pause (2 s) before the next turn, so a relay that refuses is not asked at the rate of the writes. Until this change a failed turn of an owned shared database set the error of the whole turn, and a failed turn of a received one was only its download error. The wake rule is one rule too: a database wakes the loop when its turn was clean and its work is new or moved. **Status:** the snapshot and the sweep of every database are in its entry (`cloud_sync.databases.<id>.snapshot` and `.cleanup`); the `snapshot` and `reclaim` at the top of `cloud_sync` stay the ones of the default database; `Ctx::is_default()` is deleted. `databases.all` of `/api/status` and `lastdb status` list every database with its state and spool. **Stop:** `prepare-stop` sends the spool of every open database (an owner device its entries, any other its proposals) and answers with `databases`; `head`, `acked` and `cloud` stay the default database's. `shared_database_proof` step 12 holds a shared database to this. **Admin routes and jobs** (second half): the owner routes that act on one store (`/api/db/native-status`, `schemas`, `flush`, `cleanup`, `delete-ledger`, `schema-retention` and `/api/admin/shed`) run on the database the path names (`/api/databases/{id}/db/...`), whichever database it is; a path that names none acts on the default database with the same answer as before, so what `lastdb status` and `lastdb upgrade` read is unchanged. The TTL job runs over every open database; it erases where this node may write records directly (the author of the database asks `mutation_log::admit`), and where it may not, the erasures of the node that may arrive with the log. The operation history writes the commit log of every open database (`databases.<id>.commit_log` of a line; `commit_log` stays the default database's). `databases.all` of `/api/status` has, for each open database, the report of its spool, its commit log and `requires_recovery`; `spool` and `commit_log` at the top stay the default database's. The account of what a device put on the relay (`cloud-usage.json`) counts from the spool of its own database, not from the default one's. `/health` stays the health of the database a request reaches when it names none (a store of another database that asks for a recovery is shown in its row, and does not make the node answer 503, as a database that does not open does not). `shared_database_proof` step 13 runs the admin calls and the TTL job on the default database, a shared database the node owns and one it received, side by side. Not done: the `lastdb` commands for these routes take no database (they act on the default one) |
| 7 | **Routes by permission** (section 4a, "One write call"). One selector; one write call that applies or proposes by what the grants allow; `change` and `submissions` folded into it; refusals from permissions; `access` from grants; a new API version; People follows | Medium | The API surface check; a member with `write` uses the plain write call, gets `pending`, and uses no route that exists for one kind only | Done. **7.1: the write call applies or proposes.** `POST /v1/write` asks `mutation_log::admit` what this node's key may do in the database the write names (`log_sync::write_path`), and takes the first that applies: a direct write (HTTP 200, `applied`), a proposal of one mutation (HTTP 202, `pending`, with the proposal's id; the member's device runs the record rule first), or a refusal (HTTP 403). `change` and `submissions` ask the same function and sign with the same function. No line of the node compares its key with the owner's key to choose a path: `SyncDatabase::owner()` and `DatabaseAuthor::owner()` are deleted, and every caller asks `admit` for the operation it is about to do (a log segment, a trim, the list of every stream, the deposit of the birth). `shared_database_proof` step 2 holds the owner, a `write` member and a `read` member to this, and step 13 the default database. Not done in 7.1: a proposal carries no file and one mutation; the SDK returns `applied` or `pending` from `write`, and People still calls `change` (7.3). **7.2 done: one status call, and every database serves the same reads.** `/v1/x/changes` and `/v1/x/alternate-keys` answer for every database by one selector (`exec/app_api/database.rs::target`); `Place`, `OnReceived` and the two 404 refusals for a received database are deleted. The reason for the refusals was traced and is not real: every store keeps its own list of changes and runs its own alternate-key follower from its record commits (`fold_db_core/mod.rs` starts the follower at every open; `storage/format/records.rs` wakes it at every commit), and since step 2 an entry from another node is applied by the same commit on every database. The comment that a received database "has no follower" dated from the lazy open that step 4 deleted. One status call for a write that waits, on any database: `POST /api/databases/{id}/write/status` and the `write_status` action answer `pending`, `published`, `not_accepted` or `unknown` (`log_sync::write_status`); `submissions/status` is the same call until 7.3 removes it. Stated, not lifted: a write that waits is one mutation with no file, on every database. A list is one commit and a proposal is decided one record at a time, so a list could be half accepted; the signed proposal names no file and the signed format does not change in step 7, so a write with a file needs a key that may write directly. Both refusals name what the key may do, not a kind. A write the node applied itself has no status: it does not wait, so its id is `unknown` to the status call on every database. Proofs: `shared_database_proof` steps 2b (the status call on a database with no grants, an owned shared one and a received one) and 12b (`shared_proof_reads.py`: the list of changes and a declared alternate key on the three), and step 8e (member A declares a key on a received database and reads through it after a catch-up from a snapshot). The alternate keys and the list of changes are local to a device (Tom, 2026-11-28: the keys are a sidecar, not part of the database, never uploaded), so no permission is asked for them: a `read` member declares a key too, and step 12b checks that a declaration leaves no trace on the owner or on another member and that the lookups stay current as the owner writes. 7.3a is done: the list of databases reports `default` and `may` (what `admit` lets this node's key do, from `permission::held`) and `role` for every database; one selector for every call that names a database (`Host::database_id`); grant calls, the link, a schema change and a snapshot or sweep request are served on any database where the key may and refused with 403 where it may not (`Selection`, `shareable_refusal`, `resolve_share`, `read_signed`, `find_shareable`, `find_shareable_database`, `owned_database`, `registry_store` and the "not owned by this node" refusal are deleted). A schema drop is no longer refused in a shared database: it is a write of the node's own stream like a declaration, and the log already carries it. A link is refused for the default database with 409, by data: `KeySource::NodeSeed` on its table entry. Its files on disk are sealed with keys made from the node seed itself (`E2eKeys::from_ed25519_seed(node_seed)`), and its entries on the relay with `personal_identity::read_key(node_seed, id)`; a link carries the content key of the database (`OpenedLink.content_key`), so a link of the default database would have had to carry a key that opens with the node seed alone. One read key per database is step 8. `lastdb admin storage cleanup` takes `--database`. Proof: `shared_database_proof` step 14 (`shared_proof_permission.py`). **7.3b: the old calls are gone; API version 50.** `POST /api/databases/{id}/change`, `submissions` and `submissions/status`, the `submit`, `change` and `submission_status` actions, `exec/app_api/change.rs` and the `mutationId` name of the status call are deleted; the SDK's `submitProposal`, `changeRecord` and `getShareSubmissionStatus` with them (its `write` takes an `idempotencyKey`). A row of the list has no `kind`, `access` or `selfAccess`, and a create takes no `kind` (the registry file still writes its `kind` word: the layout is step 8). `MIN_SUPPORTED_API_VERSION` is 48, the first version with the write call that proposes and the one status call. The registry lists of installed apps are filed under `APP_API_VERSION`, which stays 1, so an installed app stays listed. People 1.0.9 reads `may`, `role` and `default` and sends no `kind`. The proofs use the one write call for every proposal; `shared_database_proof` step 2 holds the removed actions to "unknown action" on the owner, a `write` member and a `read` member, and step 14 shows a schema declaration (`declare_schema`, by permission) beside an alternate-key declaration (local, HTTP 200 for a key that may only read). Still different by where a database is registered, until step 8 makes one registry: a row of a database registered from a link carries `publish`, `publisher`, `snapshot` and its registration fields, and a row of the other registry does not |
| 7b | **One grant contract** (section 5.4). One "may this caller do this" function in LastDB, called by the node, the reference relay and ExeMem; ExeMem's own admission code and the Python encoder are deleted; the node's grant call answers in the request's names; the local gates beside the grant go; People's presets are names over the four roles | Medium, across three repos | `relay_probe` against both relays with the same cases; ExeMem's deploy gate; People's sharing checks in DEV | Done, with one part left. The one function `mutation_log::admit` is called by the reference relay (#2012), by ExeMem (exemem-infra #1049) and by the node before it signs or sends a proposal (#2022). `relay_probe` proves the admission table (42 cases) and the union of grants (13 cases) against both relays (#2012, #2021). The gates beside the grant are gone (#2015). The grant call answers in the request's names and `publisher` is out of the API document (#2014). People reads those names (people #73); its presets are names over the roles and its schema scopes are gone (people #74). ExeMem's deploy checker encodes no grant case (exemem-infra #1051). Left: the checker's blob reclaim, immutability and segment proofs still build entries in Python (not grant cases); and the node's other checks of what it may do in a database branch on the kind, which steps 1 to 3 and 7 replace |
| 8 | **One layout, one registry, one read key** (sections 4a and 6). A home-format change: fresh homes in CI, and one manual copy of the primary | Large | `home-format.md` updated; every proof on fresh homes; a restore by id; the primary copied and checked before the old home is retired | Steps 8.0 to 8.5 done; 8.6 waits for the owner's day (`../runbooks/home-copy-format-16.md`) |

Order with the work in flight: the catch-up queue (`catch-up-at-startup.md`) finishes before
steps 1 to 6, which touch the same files. Its "one mechanism" item is step 5's first half and is
not redone. Step 7b touches other files and other repositories, so it runs alongside.

Rules that bind the work: no second path, no unasked machinery, one source of truth, no
migration code, tests stay retired so proof is the CI proof jobs, no local builds, the primary's
home is never copied or run as a copy for a test.

## 8a. Steps 7 and 8 in detail (Tom asked for this plan on 2026-11-30)

Each row is one change, proven in CI on real nodes with synthetic data, each job under ten
minutes. Every proof runs the same case on a database with no grants, on one this node owns with
grants, and on one it received, and compares them.

**Before step 7:** step 6 (one sync loop) and the member-side check (`acceptance-rules.md`
section 3a) merge first. All three touch the same route files.

### Step 7: one write call

| | Change | Proof |
|---|---|---|
| 7.1 | **The write call applies or proposes.** On any database the plain write call asks the one function what this node's key may do: with "write directly" the write is applied; with "propose" it becomes a proposal and answers `pending` with its id; with neither it is refused with the reason. No line compares the node's key with the owner's outside that function; the last such comparisons in the node (`permission::owner()` and its callers) become questions to the function. `change` and `submissions` still exist in this change and call the same code | A member writes with the plain call and the owner publishes it; a `read` member is refused; the owner's own write is unchanged; `change` gives the same answers as the plain call |
| 7.2 | **One status call, and every database serves the same reads.** One call answers `pending`, `published` or `not_accepted` for a pending write on any database. Alternate-key lookups and the list of changes are served for a received database, after the reason they are refused today is traced | A member's device declares an alternate key on a received database and reads through it; an app follows the list of changes on one; the status call gives the same answers the old one did |
| 7.3 | **The list and the sharing calls go by permission; the old calls go.** The list of databases reports what this node may do, not a kind. Sharing calls work on any database this node owns. `change`, `submissions` and `kind` are removed. New API version. People, Social and the SDK follow, merged back to back with it | The API surface check; People's DEV sharing checks on the new version; no route is left that exists for one kind only |

### Step 8: one list, one folder, one read key

Every part of step 8 changes the home format, and each home-format change costs one manual copy
of every existing home. So the parts are built and proven one after another **behind one new
format number**, and existing homes move once, at the end.

| | Change | Proof |
|---|---|---|
| 8.0 | **A guard, before anything else.** Confirm, with a CI case, that `lastdb upgrade` does not move a home onto a build with a different home format: it refuses or rolls back, and the home keeps running the old build. The primary takes nightlies by itself, so this must hold before a new format reaches a nightly | Done. `owned::preflight_home` runs at the top of `Host::boot_inner` before `ensure_node_home` or `clear_prior_shutdown_proof`, refusing an incompatible `databases/registry.json` with zero home mutation; `check_home_format` scans both `data/` and `databases/*/data/`. `upgrade_format_proof.py` proves both the live `upgrade --pair` refusal (`download`, exit 2) and stopped-home zero-mutation refusal in `installed-apps.yml`; `upgrade_proof.py` (`upgrade_cross_format.py`) turns around automatically when the previous nightly and the build under test differ in `--accepted-home-format` |
| 8.1 | **One registry.** Received databases become rows of `databases/registry.json`. A row holds the id, a name, the relay, and how this node holds the read key (derived from its secret, or given, with the link it came by). One limit for every database, or none | Done. `HOME_FORMAT = 16` (`RECORD_NODE_BYTES` updated, `RETIRED_SHARED_NODE_BYTES` kept at 15 for `record_inline_files.py`). `databases/registry.json` (`FORMAT = 2`, `REGISTRY_LIMIT = 1 MiB`) holds `default_id` and `databases` (`Entry` with `read_key: Derived | Given { key, owner, link }` and `relay`), removing `Kind`. `share_cache` and `registered_share` are deleted; `owned::Tables` registers links, `databases::entries` and `Host::database_id` read only `owned`, and the 32-database cap is gone (`shared_proof_many.py` registers 33 received databases and restarts). `alternate_index_proof.py` builds its damage daemon via `--omit-alternates` instead of a format-15 nightly |
| 8.2 | **One folder shape.** Every database at `databases/<id>/data`, the default one included. Files that belong to the node (`app-grants.json`, the sockets) move out of the default database's folder. `local-file-refs.json` belongs to a database, not to the node, and stays in each database's folder | Done. Every database store (the default one, one this node made and one it received) is at `databases/<id>/data`, and a staged snapshot is at `databases/<id>/data.restore`. `<home>/data` and `received-databases/` no longer exist and no code opens them as a store. The node and `lastdb upgrade` only look for them to refuse such a home (`owned::preflight_home`, `check_home_format`). `folddb.sock`, `apps.sock` and `app-grants.json` sit in `<home>/`. The `lastdb` command, the app launcher, the SDK, the updater checks and every proof script look in the new places only. `HOME_FORMAT` stays 16: step 8 is one format and no home of format 16 exists outside CI. Proof: every proof on fresh homes, the restore from a phrase and the catch-up proofs |
| 8.3 | **One read key.** Every store is sealed with its database's read key, the default database included | Done. One function, `owned::content_keys(seed, id)`, gives the store keys and the read key of every database this node derives, the default one included; `KeySource::NodeSeed` is deleted and the registry row says derived or given. The default database's store was sealed by `E2eKeys::from_ed25519_seed(seed)` and its log by `personal_identity::read_key` (`lastdb:database-read-key:v1:<id>`); both derivations are removed, with `Sealer::for_node_seed`, `DatabaseAuthor::of_home` and `personal_identity::snapshot_device` (the snapshot stream of the default database now comes from `database_birth::shared_snapshot_device` like every other). There is no reader of the old sealing: a format-16 home written by an earlier 8.x build is not a case (no format-16 home exists outside CI), so `HOME_FORMAT` stays 16. The 409 refusal about the key (`KeySource::NodeSeed`) is gone because the key is no longer special. The personal (default) database is never shared: `share/link` and `share_link::issue` / `content_key` refuse it with 403 `the personal database is never shared` (owner socket and app socket alike); a link of any other database is decided by one rule: what the signed grants let this node's key do there. The node keeps no sharing spec (removed on 2026-12-02: the owner decided that a database needs no note of its own; see 8.7). Proof: `shared_database_proof` step 14 (that refusal on both sockets, links of made-here databases still served), the fresh-home proofs, and the personal database proof's restore from the phrase and snapshot catch-up |
| 8.4 | **Restore by id.** One restore call names a database. One whose read key this node can derive is restored from the recovery phrase alone | Done. `lastdb backup restore --recovery-phrase-stdin --into DIR [--database ID]...` restores the default database, which a home always has, and each database named by a `--database`. Every one goes through one function (`log_sync::restore_databases`): the relay's birth is read and verified (signed by the database key, owned by this node's key) and used to find the snapshot, the newest snapshot is installed in `databases/<id>/data`, the staged home's registry gets a row, the one open opens the store, and the one sync turn's reading steps run (`turn::birth_of`, `keep_birth`, `adopt`, `incoming::receive`). `restore_personal_database`, `Ctx::default_database`, `Host::boot_for_signed_restore` and `boot_for_snapshot_restore` are gone. One step still differs by data: the working birth of the default database is computed from the seed (`held_birth`), and that of another database is the row its store holds or the one `learn` finds. It stays because the seed birth is the one derivation that needs no relay at all and is what the node signs under; a change would touch every sync turn and is not part of restore. The restore compares the relay's birth hash, under which the snapshot was verified, with the working birth, for every database, and refuses a restore where they differ. The search for the birth asks only streams that hold one entry, at most 256, so a restore reads at most three entries beyond the tail: the snapshot entry, the birth, and the one entry of the snapshot stream when it is listed first. The restore refuses a home that already holds a registry or a store. The report is `{ok, databases: [{database_id, devices, through, replayed, snapshot}], peak_memory_bytes, destination}`: the flat fields of the old report moved into `databases`. A row of a restored database that is not the default has the id for its name (the name is not on the relay). It holds no sharing spec, as no row does. `share/link` on such a row is served like on any database where this node's key signed the birth: the owner can grant and can mint a new link, and members keep their read key and their grants (they are in the log). A database this node received has a read key that its link gave; the phrase does not derive it, the relay holds nothing of that id under this node's key, and the restore ends with `the relay holds no database <id> for this recovery phrase` and leaves no home. That is the open question of section 9, left open. Proof (a lost home is rebuilt from the phrase: the default database and a shared database this node owns both come back): personal proof step 24 (`personal_proof_by_id.py`, part `uplink`): one call restores the default database and a shared one, each with its snapshot and tail, and the restored home writes in the shared database and the owner reads it |
| 8.5 | **Documents.** `home-format.md`, the home-copy runbook for the new format, this document | Done. `home-format.md` describes format 16 as merged (folders, node files, updater files inside the home, restore by id). The runbook is `docs/runbooks/home-copy-format-16.md`: both nodes run, `scripts/operations/home_copy.py` reads the old one and writes the new one through the normal calls. The `upgrade` job of `log-sync-proofs.yml` rehearses it with the owner's published build (`nightly-20261201-b2d0bf971`, format 15, API 50) as source and the build under test as target, about 20,000 synthetic records in 108 schemas |
| 8.6 | **The primary moves, once.** Scheduled with Tom. A fresh home on the new build; the records are read from the old node and written to the new one through the normal calls; a restore check of the new home; then the old home is retired. The automatic upgrade is held for that window | The new home's record counts and a sample of reads match the old; the first snapshot of the new home is published; `lastdb status` is healthy; the old home is kept until Tom says to remove it |
| 8.7 | **No sharing spec.** The owner decided on 2026-12-02: "let's remove the note. You don't need a note." A database has no sharing spec in its registry row, `sharingMode` on a create is refused, and `share/link` asks only what the signed grants let this node's key do there (the same rule for every database), after the refusal of the personal database by its id | Done. Gone: the `spec` member of a row (an older registry that holds one is read and the member dropped, nothing keeps it), the spec check of `share/link`, `POST /api/databases/spec`, `bindDatabaseSpec`, the `database_policy` crate. API version 52 (also its minimum). The members that were kept for one release because an installed People read them are removed too: a create that sends `sharingMode` is refused as an unknown member, and a list row carries no `sharingMode` and no `spec` (People 1.0.12 sends and reads neither). The socket API number did not move: no route or capability changed. The registry file reader still reads and drops the `spec` member of an old row |

### What needs Tom

- **Before 7.3 merges:** nothing new. The API version change is decision E. 7.3b merges after People 1.0.9 is installed on the primary's machine: People 1.0.8 sends `kind` on a create, which API 50 refuses.
- **Before 8.6:** a day and time for the copy of the primary, and the go-ahead. Until then the
  primary stays on the old format and keeps working; 8.0 makes sure of that.
- **Open:** how a node gets back the read key of a database it received after it loses its home
  (section 9). It does not block steps 7 or 8.

## 9. Not known yet

- What the new home does on its first start with the owner's cloud account while the old home's streams are on the relay. Read from the code, not run (the old key derivation is deleted, so no build can make such a stream): see the runbook, section "Cloud".
- Whether any record of the owner holds an inline file. A read gives only its checksum, so the copy script stops at such a record and names its schema.

- ~~Whether a received database can offer the list of changes and alternate-key lookups to
  apps.~~ Traced in step 7.2: it can, and it does. Both are local to a device: every store keeps
  its list of changes and its alternate-key sidecar from its own commits, nothing of them is
  signed or sent, so no permission is asked. The refusal dated from the lazy open of a received
  store, which step 4 deleted.
- ~~Why removing a schema is refused only on shared databases.~~ It is not refused since 7.3a: a drop is a write of the node's own stream.
- ~~Whether a published build can print format 16 and still not open a later format-16 home.~~ It can. Builds between 8.1 (#2067) and 8.2/8.3 (#2070, #2072) print the same marker bytes as later builds (`format=16`, `home=disk-run`, `cas=disk-cas`) but use another layout and sealing, so they are not compatible with later format-16 builds. Stable 0.23.62 was the only one listed (DEV only; its updater proof failed, so PROD never held it) and was withdrawn from DEV on 2026-12-02 (seq 29). The proof cannot tell these builds apart by what it reads, so a withdrawal is the guard.
- What opening every received database at startup costs, and why the limit is 32.
- Who uses the local-only databases.
- ~~Whether the personal store can be sealed with its read key without the copy of step 8.~~ It cannot: step 8.3 seals the default store with its read key, and a home sealed the old way is moved by the one copy of step 8.6.
- How a node gets back the read key of a database it received after it loses its home. Today the
  key lives only in that home's registry.
  Proposed in `received-read-key-recovery.md` (2026-12-04): keep each accepted link as a record
  of the personal database, which the phrase already restores, and accept the links again at
  restore. Waits on Tom.
- ~~Where the sharing spec of a database should live so that a restore brings it back.~~ Nowhere: the spec is removed (step 8.7).
