# Design and plan: a device that fell behind catches up at startup

Date: 2026-11-29, updated 2026-12-18. Status: approved on
2026-11-29; built and on `main` (section 9 names the pull request of each step). What is not
proven is said where it applies (sections 3a, 3b and 8).

Related: `unified-sharing.md` (section 3, "Cleanup is only a new snapshot", and the open item of
stage 4, which this closes), `personal-database-signed-log.md`, `shared-databases.md`,
`relay-protocol.md`, `../home-format.md`.

Sections 1 and 2 describe the state before this work (`main` at `5ad4cc75f`). The code is in
`lastdb_node/src/log_sync/personal/catch_up.rs` and `catch_up/`, `startup.rs`,
`lastdb_node/src/snapshot_move.rs` and `lastdb_node/src/soft_restart.rs`.

## 1. The problem

When the owner publishes a new snapshot of a database, the relay deletes every entry that the
snapshot covers. It does this at once and keeps no margin. A device that had not yet read those
entries is **behind**: what it needs is gone, so it must take the snapshot instead. The relay
tells it so with HTTP 410 on `log.read`.

Before this work:

| Device | What happened when it was behind |
|---|---|
| A new device, or one that never wrote to the database | Shared: restores in place. Personal: `lastdb cloud restore` into a new home |
| A device that already signed anything on the database (an owner device that wrote, a member that ever proposed) | Refused. It is told to open the database in a new home |

The refusal exists because the snapshot is the owner's copy of the store. Swapping it in loses
two things that live inside the store:

- **The device's own numbering.** The snapshot records the device's stream at the position `P`
  the owner had read. The device has signed up to `Q`, which can be higher. On the owner's copy
  it would sign its next entry as `P+1`, a number it has already used.
- **Its unsent work.** Entries signed but not yet sent are rows in the store being replaced.

A new home sidesteps both only because it starts a new, empty stream. For a member that is
heavy: the home is the whole LastDB, not one shared database.

### How often

A routine snapshot is taken every 25,000 entries the owner's device signs on that database, or
on request. A device is hit when it has unread entries at that moment and has ever written.

| Database | Between snapshots | Who is hit |
|---|---|---|
| Quiet share, about 100 writes a day | About 8 months | Almost nobody |
| Busy org, about 5,000 writes a day | About 5 days | Any active member away for a week |
| A personal database with about 40,000 entries a day | About twice a day | A second device left off overnight |

A device can be behind without restarting: a closed laptop (the program is frozen, not stopped),
no network for days, the relay unreachable, or a start with no network.

## 2. The rule

One process for every database: the personal database, a shared database this node owns, and a
shared database it received. No kind has a path of its own.

1. **A database that is behind is caught up during startup, before the program accepts
   requests.** Startup restores the newest snapshot, puts back the device's own numbering and
   unsent work, and only then opens to apps.
2. **A running program that finds a database behind soft-restarts at once.** It does not keep
   serving and it does not download in the background. Startup does the download.
3. **Only one store is ever open for a database.** There is no second copy loaded beside the
   first, and no in-process swap.
4. **The existing home is kept.** Same home, same device ID, same stream. `lastdb cloud
   restore` into a new home stays for what it is for: a new device, or a lost home.

### Where each stream resumes

The newest owner-signed snapshot entry is the discovery record for the database. It
identifies the manifest and records the last included sequence, entry hash and time for
each writer and device in `through`. A snapshot through 12 on A and 47 on B means the
node next reads 13 on A and 48 on B. A stream first seen after the snapshot starts at
1. Each writer keeps its identity and numbering. The first new entry must chain to the
recorded hash. The creation stays separate and is always retained.

When a listed stream has a gap, LastDB consults the signed entry again. A trim, a
missing log segment, a forward jump or an early end to the stream can trigger discovery.
A failed page is narrowed to one item so a later missing segment cannot hide earlier
entries. The snapshot must cover the missing range for that writer and device. If the
range has no known end and the listed head is higher, LastDB also checks that it can
read the first entry after the snapshot. An unrelated missing file, a denied request,
an unknown format or a failed integrity check cannot authorize a snapshot switch.

Startup checks the signed entry again and downloads that exact snapshot. A snapshot
that would lose applied work is refused. The node retains its own signed writes and
unsent files while it resumes each stream. When the gap remains uncovered, the device
keeps its store and retries without advancing past the gap.

If cleanup overtakes a fresh `lastdb cloud restore` while it reads later entries, the CLI
can retry once in a new staging folder with the same device ID. Before publishing the home
it checks that the same databases remain available, no selected snapshot went backwards,
and a newer snapshot of the affected database covers the missing stream position.

## 3. The startup step: "open this database caught up"

One function replaces the bare open at the three places a store is opened:

| Kind | Where it opens today |
|---|---|
| Personal | `Host::boot_inner`, `lastdb_node/src/host.rs`, before any socket listens |
| Shared, owned | `Tables::open` → `store::open`, `lastdb_node/src/host/owned/` |
| Shared, received | `open_receiver`, `lastdb_node/src/registered_share/store.rs`, on first use. Startup adds one pass over the databases that have a mark |

Since `one-database-type.md` step 4 the three are one place: `databases::open`
(`lastdb_node/src/host/databases.rs`) opens every database when the node starts, a received one
included, and when a request makes or accepts one.

The steps:

1. **Decide.** Resume any unfinished adoption or replay. Ask for the heads and one
   item of each stream the store is behind on. Recheck an earlier gap in case the
   missing item became readable. If a gap remains, verify the snapshot as described
   above. On the initial check, if an answer takes more than five seconds, serve the
   current store and defer checks for other unmarked databases to a later sync turn.
   Rechecking a known gap uses the normal transfer timeouts so a slow segment on one
   stream cannot repeatedly prevent recovery of another.

   The 5 seconds are for one answer, not for all of them. The relay lists the streams of one
   writer in one call, so the question takes one call for the owner and one for each member
   that proposes. Until 2026-11-30 one limit of 5 seconds covered all of them: a member of a
   database with 26 members that propose, on a relay that answered every call, was not
   found behind at its start, served, and then restarted in place. The owner's streams are
   asked first, because a sweep drops their entries with every snapshot, so a database that
   is behind is found after two answers in the usual case. A start of a database that is not
   behind still makes every call: its length grows with the number of members that propose
   (section 8).
2. **Download.** Fetch the snapshot's files into a staging folder beside the store, each checked
   against the signed snapshot entry and its manifest. Free disk space is checked against the
   manifest's size first.
3. **Set aside the own stream.** Open the old store without serving it, copy out the device's
   own stream to a folder beside the mark, and close it. The own stream is:
   - the row naming the newest entry this device signed;
   - the position the relay has confirmed;
   - every unsent entry, with its sealed file;
   - for a member, its own-proposal rows, so it keeps the status of its proposals.
4. **Move the snapshot in.** One function does it for every kind
   (`lastdb_node/src/snapshot_move.rs`), and only while no store is open on the folder. Three
   moves: the marker, `disk-run` and `disk-cas`; everything else in the store's folder stays
   where it is (section 6). The start that installed the snapshot and kept the own stream marks
   the move as begun (the file `moving` in the staging folder). It then closes every store and
   opens them again, in the same process: nothing is served yet, so nothing else holds a store
   (`serve_node` in `lastdb_node/src/main.rs`). Every place that opens a store calls the move
   first (the one open, `databases::open`), so that open moves the pieces
   in, and a second pass of the startup step adopts. A stop in between is finished the same
   way by the next start. The mark holds what the adopt checks the store against, so nothing
   is downloaded twice. No store is closed and opened again under a program that serves. Every
   database that is behind at a start is prepared in that start, so one reopen moves all of
   them in. Before it opens a store again, the start waits until nothing holds a closed store
   (section 3a).
5. **Adopt.** Open the new store. Put the own stream back: the spool starts at the device's
   confirmed position with the unsent entries queued again, the same bytes and the same numbers,
   never re-signed. Signing continues from the device's own newest entry, never from `P`.
6. **Read back.** The device's own entries after `P` are still on the relay, because cleanup
   deletes only what the snapshot covers. They are read through the normal receive path, like
   any other device's stream, and applied with the normal rule (the newest stamp wins for each
   part of a record). The unsent entries are applied the same way. The start does not go on
   before this ends while the relay answers (section 3b).
7. **Finish.** Remove the mark. Accept requests. The alternate-key entries of a marked field
   are rows of the store, so the snapshot carries them and the node has nothing to build. A fill
   that was running when the snapshot was cut goes on from its work row (see
   `native-alternate-keys.md`).

The normal sender then sends the unsent entries. Nothing about them is special.

## 3a. The second open in one process

Step 4 opens every store a second time in the process that closed it. A new process starts
with nothing in memory; this one does not. The audit of 2026-11-30 read what the first open
and the first pass of the startup step leave behind, and what the second open meets. Nothing
is served between the two: no socket listens, no background job runs, no sync turn runs.

| State that outlives a store | What the second open meets |
|---|---|
| The lock of each store folder (`disk-run/LOCK`, `disk-cas/LOCK`), held until the last handle on the store drops | **Was a defect.** The close flushes, but a handle can outlive it: a cleanup step that was pending when the store opened runs beside the store and holds it for one step, and the follower of the alternate keys holds it to the end of its step. A store opened again while one was held either failed to open (the node exited), lost its alternate keys until the next start (the sidecar did not open, which is only logged), or, for a store being replaced, left the old store running on a folder whose files had been moved away. Now the start looks at every lock and waits until none is held (`snapshot_move::released`, at most 30 seconds). If one stays held, the node restarts in place: a new process holds nothing. `move_in` refuses a store that is held |
| The author of each owned shared database, by home and database (`database_author.rs`) | Replaced: each open of the store registers a new author. A device that joined binds the birth again in the second pass, when the sync of the database is built (`SyncDatabase::of`) |
| The author of the personal database | Not kept: each open makes it |
| Turn locks, by home and database (`engine.rs`) | Reused. The first pass let go of each one when it returned |
| Sweep refusal counters, the refused-snapshot memory, the publish slots, the snapshot lane, the guard for cloud work, the submit locks, the writer watch of the TTL sweep | Empty. Only a sync turn, a background job or a request touches them, and none ran |
| The wake flag | A wake left set makes the first turn run at once, which it does anyway |
| The mark of a move that waits (`snapshot_move.rs`), the request for a soft restart | Taken by the start between the two opens |
| The hold of an updater (`prepare-stop`) | Not set: only a request sets it |
| The HTTP client, the relay environment, the device id, the start time, logging, the crash hook | Made once for the process and meant to be shared |
| Signal handlers, the sockets, the worker pools, the background jobs | Made after the last open, once |
| Tasks of the first stores: the cleanup worker, the merge thread | Each ends when its store is gone. The wait above is what proves it |

The proofs hold every kind to this: a start that catches up prints that every store closed
and opens again exactly once, and no line that says a store was held. A node that opened its
stores twice in one start then goes on without a restart: it writes and sends, an owner
device takes the next snapshot and sweeps the relay, and the turns after it leave every node
equal (`shared_database_proof` step 8e, `personal_database_proof` step 16c).

Not proven: the case in which a store stays held. No CI case holds a store past its close;
the wait and the restart in place that follows it are read, not run.

## 3b. The read-back holds the open

Between step 5 and the end of step 6 the store is the owner's snapshot with the device's own
stream put back. It does not hold yet what the device's own entries after `P` wrote: the
entries the relay holds (`P+1` to the confirmed position) and the unsent ones. A request served
then would not find a write that this device made and LastDB acknowledged.

The rule (2026-11-30): requests are accepted once the database is caught up. An
acknowledged write is not missing from a read while the relay can be reached.

- The start reads back and applies until the store holds every own entry
  (`catch_up/replace.rs`, `finish`). One pass reads everything the relay holds. An own entry
  that cites an entry of another stream waits for a later pass, so the start runs another pass
  while each pass applies more of the own stream.
- The start gives up the read-back, and the node serves the store as it is, in three cases:
  the relay cannot be reached (no answer, or a 5xx answer after the client's own retries); the
  relay refuses the read (any other answer: a refusal does not change by asking again); a pass
  applies nothing more of the own stream.
- The mark stays `applying`. The database sends nothing. Each sync turn tries again, and the
  first one that reaches the relay reads back, applies, and removes the mark.

**What apps see while a database is `applying`.** The database answers. A read returns the
snapshot: everything every device wrote through the snapshot, without what this device wrote
after the position the snapshot has of its stream, sent or unsent. For a member, the status of
its own proposals is kept; the records they made appear when the entries are read. A write is
accepted, is read back at once, and is sent after the catch-up ends, under the next number of
the stream. `GET /api/v2/status` says so, in `cloud_sync.databases.<id>.catch_up`:

| Field | Meaning |
|---|---|
| `phase` | `behind`: the next start takes the newest snapshot. `replacing`: a start is putting it in place. `applying`: the store is the snapshot, and the own entries are not all applied |
| `own_through` | With `applying`: the newest entry this device signed. The store holds what its entries wrote once the object is gone |
| `cause` | Why the catch-up waits: what the last start, or the last try to read on, ended with |
| `relay_reached` | `false`: the last try got no answer from the relay. `true`: the relay answered. Absent before a try |

The object is absent when the database is caught up. It is the mark, shown: there is no
second state.

Not proven: the two other reasons to give up (a refusal, and a pass that applies nothing).
No CI case makes the relay refuse a read of a device's own stream or leaves an own entry
waiting; that code is read, not run.

## 4. A running device: soft restart

When a sync turn finds a missing range covered by a verified snapshot, the program takes these steps.

1. The program writes the mark for that database. That database does not send in that turn.
2. The program stops cleanly with the existing shutdown (requests in progress finish, every
   store is flushed) and **re-launches its own program in place**, with the same arguments and
   environment.
3. Startup runs from the top and does the step in section 3.

Why the program re-launches itself and does not exit and wait to be started:

- On a Mac the system does not always start an exited service again. The upgrade of 2026-11-29
  left the primary stopped that way, and `lastdb upgrade` works around it by starting the program
  from outside.
- A program started by hand, or by the CI harness, has nothing to start it again.
- To the system a re-launch in place is the same running program.

Rules for the re-launch:

- It runs the exact program file the process was started from, so it never picks up a newer
  version by accident.
- It does not happen while `lastdb upgrade` holds writes for a stop (`prepare-stop`). The mark
  stays, and the program restarts once the hold ends.

Why a running program does not close and reopen its stores in place: it serves. Requests and
sync turns hold stores, and state built by them outlives a store (author bindings, sweep
counters, the cloud work guard). A fresh start has none of it. The start itself does open its
stores twice in one process (section 3, step 4), because it serves nothing yet; section 3a
lists what that second open meets.

**How many re-launches.** A device that was stopped when it fell behind re-launches never: its
start catches up and serves. A running device re-launches once, when it reads behind. A
device that joins a database after a sweep has no store of it yet, so nothing serves that
store: the join installs the newest snapshot before the store opens for the first time
(`catch_up/join.rs`, `one-database-type.md` step 4), and the node re-launches never and opens
no store again. Until that change a join re-launched once. A member that accepts a link
before the owner granted it anything, or while the relay cannot be reached, re-launches never
too: the store of a database opens only once the node holds its birth. Until then the database
waits in the table of the node with the cause (`waiting for a grant`, `waiting for the relay`),
`/api/v2/status` (`databases.waiting`) and `lastdb status` name it, and a request to it is refused
with the cause (HTTP 503). Each turn asks the relay again, and the turn that learns the birth
installs the snapshot and opens the store (`log_sync/waiting.rs`). The numbers are the same for every kind of database, and the proofs print them
side by side and fail when they differ (`scripts/operations/proof_catch_up_trail.py`). The node
prints one line for each change of the mark (`lastdbd: catch-up of <database>: <phase>`).

**What apps see.** Every database on the device and both sockets go away for the clean stop, the
start, the download and the catch-up. Apps reconnect. The length is dominated by the download,
which is one full snapshot, the same as a new device. It is not measured yet.

## 5. When the catch-up cannot finish

Startup must not loop.

- If the download, the check, the disk space or the copy of the own stream fails, startup records
  the cause and the time in the mark, **opens on the old data and serves**.
- If a later step fails, the old store is already replaced. The restored store holds the
  device's own stream. The read-back and the apply of the unsent entries hold the open while
  the relay answers; when the relay cannot be reached the node serves the restored store, says
  so in the status, and the next sync turn that reaches the relay does what is left
  (section 3b). The database sends nothing until it is done.
- The running program does not soft-restart again for that mark until a minimum wait has passed
  (10 minutes) and the cause can have changed. The program learns that from a sync turn: a turn
  that reaches the relay and reads behind again shows the relay is reachable, and the restart
  that follows tries the download and the disk again.
- A start writes "not finished" and the time into the mark before it tries, and the real cause
  when it fails. So a start that is killed half way also leaves a cause, and cannot loop.
- The mark is the only state. There is no separate counter file.
- A device that starts with no network opens promptly on the old data. The first sync turn that
  reaches the relay and reads behind then follows section 4.

### Crash safety

| Stopped at | On disk | Next startup |
|---|---|---|
| Mark `behind`, download incomplete or complete | Old store, staging | Downloads again, then copies the own stream out of the old store (the old store is the truth) |
| Mark `replacing` (the own stream is copied), the move not begun | Old store, staging, the copy | Starts again from the old store: downloads, copies the own stream again (the old store is the truth) |
| The move begun (`moving` in staging), some pieces moved | Mixed pieces, staging, the copy | The open of the store finishes the move before anything reads it, then as the row below |
| Moved, not yet adopted | New store, the copy, the mark, no staging | Adopts with the copy. Nothing is downloaded again |
| Mark `applying` (adopted, not yet read back) | New store with the own stream | Reads back and applies before it serves, while the relay answers; a running node does the same in its next turn |
| Mark removed | New store | Deletes the old files and the copy |

An unsent entry is always in the old store or in the copy until the new store holds it and the
mark is gone.

## 6. What the snapshot does not carry

| State | What happens |
|---|---|
| The device's own stream and unsent entries | Set aside and put back (section 3, steps 3 and 5) |
| A member's own-proposal rows | Copied with the own stream |
| Unsent sealed files (`disk-run/accepted-files/`) | Replaced with `disk-run`; put back from the copy |
| `local-file-refs.json` | Stays in the store's folder, `databases/<id>/data/`. Only the marker, `disk-run` and `disk-cas` move |
| `app-grants.json`, the sockets | Not in a store's folder. They sit in the home |
| `log-sync/<db>/*` (device ID, usage counters, snapshot and cleanup records), `registry.json`, `identity.key` | Untouched |
| Schemas, records and file blobs | In the snapshot; later changes arrive as entries |

## 7. Decisions (2026-11-29)

| Question | Decision |
|---|---|
| Which databases | Every one, with no difference |
| Where the catch-up runs | In startup, before requests are accepted |
| A running device that finds it is behind | Soft restart at once; startup does the download |
| How the soft restart is done | The program re-launches itself in place |
| Not enough disk, or the catch-up fails | Clear status, serve the old data, try again later. No second process |
| A connected device pushed behind (below) | Accepted for now |

**A connected device can still be pushed behind.** A connected device reads about every two
seconds. If the owner writes faster than it reads, or a manual snapshot lands in the middle of
its read, the relay deletes entries it had not read yet, though it never went offline. It then
soft-restarts and catches up like any other device. The alternative was a margin: the relay
deletes one snapshot late. That costs relay storage and changes "cleanup is only a new snapshot",
so it is not built. The step-3 proof counts how often it happens, and the margin can be added if
it is not rare.

Considered and dropped on the way:

- Restore in place only for shared databases, with the store stopped (the first build).
- A live swap: load the new copy beside the old one and move a pointer. It needs a second open
  store, rounds of copying writes that arrive meanwhile, and a movable handle for the personal
  store, which about 60 places in the node hold directly.
- Download while serving, then restart. Dropped so that no new write goes into a store that is
  about to be replaced, and so that a device that starts behind and one that finds out while
  running follow one path.

## 8. Not known yet

Each is settled by reading the code or by the CI proof of the step that depends on it.

- How long startup and catch-up take on a large home.
- How long a start takes for a database with many members that propose. The start, and every
  sync turn, lists the streams of each of them in a call of its own (`member_streams.rs`). On
  the LastDB Cloud DEV relay one listing for a database with 26 such members did not end within 5
  seconds at a start; its length was not measured. One call that lists every writer exists
  for the owner's sweep only.
- Settled: the Mac's service entry stays the same job after a re-launch in place. A hosted
  Mac installs a second personal device with `lastdb service install` as the LaunchAgent
  `com.edgevector.lastdbd`, lets it fall behind and restart in place, and asks launchd:
  the job is `running` with the process ID it had, the daemon reports the same process ID
  and start time, and the sockets answer (`scripts/operations/macos_soft_restart_proof.py`,
  job "soft restart of a LaunchAgent" of `log-sync-proofs.yml`). The job is not a merge gate.
- Whether records that point at a file by its path (`local-file-refs.json`) stay valid.
- What an app that follows the list of changes sees after the catch-up. The new store has a new
  change-list ID, which is the documented restart signal.
- Settled: the receive code runs for the personal store before the node serves. The start runs
  it right after `Host` is built and before the sockets bind (`personal_database_proof`, steps
  16b and 16c).

## 9. Plan

Four changes, in order. The order changed on 2026-11-30: the soft restart comes second, so the
least known part is proven early. Each is proven in CI on real nodes with synthetic data, each job under
ten minutes, and every device in a proof holds one unsent change when it falls behind.

| Step | Change | Proof | Status |
|---|---|---|---|
| 1 | A restored store keeps the device's own stream. The startup step for owned and received shared stores. Delete the in-process swap (`replace_store`, `replace_replica`, the swap in `shared_restore.rs`) and the refusal | `shared_database_proof`: a member that proposed, and a second owner device that wrote, each stopped and behind at restart. Same home and device ID, records equal the owner's, the unsent change arrives and is decided, the numbering continues | Done (#2007) |
| 2 | The running device: mark, soft restart at once (`lastdb_node/src/soft_restart.rs`), the guard of section 5 | The re-launch itself: same process, sockets back, apps reconnect, arguments and environment carried. For shared databases end to end: a running member and a running second owner device fall behind, re-launch themselves and catch up. A second case makes the catch-up fail and shows the program opens on the old data and does not restart again. The proof reports how many connected devices were pushed behind | Done (#2007) |
| 3 | The same step for the personal store. New text for a device that is behind | `personal_database_proof`: a second personal device, stopped and behind, and running and behind | Done (#2009) |
| 3b | One mechanism for every kind: the snapshot moves in only before a store opens (`snapshot_move.rs`), the start hands over with a re-launch for every kind, and the in-host close, move and reopen (`install_store`, `install_replica`) is deleted | Both proofs print the phases of the mark and the re-launches of a stopped and a running device of each kind side by side and fail when they differ | Done (this change) |
| 3d | The start opens the stores again in the same process to move a snapshot in, in place of a second re-launch: a stopped device re-launches never, a running one once | The side-by-side trail of both proofs: 0 re-launches stopped, 1 running, 1 joined, for every kind | Done (this change) |
| 3e | The second open in one process waits until nothing holds a closed store, and restarts in place when one stays held (section 3a) | Both proofs: every kind opens its stores again exactly once and reports none held; a node that did so writes, sends, takes a snapshot and sweeps without a restart | Done (this change) |
| 3c | Startup waited for the alternate-key lookups of a store that a snapshot replaced | Removed with the sidecar (`native-alternate-keys.md`, step 4): the entries are rows of the store and come with the snapshot, so there is no wait and no `lookups` line | Removed |
| 3f | The read-back of the device's own entries holds the open while the relay answers; without the relay the node serves and says so in `cloud_sync.databases.<id>.catch_up` of `/api/v2/status` (section 3b) | Both proofs, every kind. Running and behind with one entry on the relay after the snapshot's position and one unsent: the first read after the start holds both (`shared_database_proof` 8f, `personal_database_proof` 16c). The same with the relay shut the moment the snapshot is installed: the node serves the snapshot without them, the status says `applying` and `relay_reached: false`, it takes a write, and a turn catches it up when the relay is back (8i, 16d) | Done (this change) |
| 4 | Documents (`unified-sharing.md`, `shared-databases.md`, `../home-format.md`) and the failure-review checklist | — | Not started |

Rules that bind the work: every database runs the personal database's code; no second path; no
migration code; tests stay retired, so proof is the CI proof jobs; no local builds.

Not in this plan: a margin on the relay (section 7), and any change to how often a snapshot is
taken.
