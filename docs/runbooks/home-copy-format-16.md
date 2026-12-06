# Runbook: move the primary home from format 15 to format 16 (step 8.6)

Owner's method (Tom, 2026-12-01): "Just open up both and then read from one and write into the other."
The old node keeps running on the old home. A second node of the new build runs on a new home in
another folder, with its own sockets. `scripts/operations/home_copy.py` reads the old node and writes the
new node through the normal calls. Then the counts and records are compared, and the homes change places.
No export format, no dual-layout code, no migration code. The old home is never changed.

Executable by an agent with the owner watching. Nothing here runs before the owner names the day.
Source: the old node is `0.1.0-nightly.20261201.gb2d0bf971` (format 15, API 50). Target: a build of main
(format 16, API 51). The size: 108 schemas, about 20,000 records, 16 installed apps.

CAUTION: Do not turn off cloud backup on any home. Do not run anything of this on the owner's machine
before the owner says so.

## What is read and written, and what is not

| Item | How it moves |
|---|---|
| Schemas (with marked fields) | The script declares each on the new node (`/api/apps/declare-schema`), same definition |
| Records of the default database | The script: key listing, reads of 64, creates of 100 |
| Files of records | The script: read with `file_dir`, write with the path. The folder `FILES` must stay (the new node reads those files again for each snapshot) |
| `identity.key` | `cp -p` to the new home before its first start. Same identity. Mode 0600 |
| Cloud account | New home: `lastdb backup connect --existing --env prod --api-key-stdin --expected-user-hash H` (key from LastSecrets, by pipe) |
| `app-grants.json` | Not copied. `lastdb app install <app>` for each of the 16 apps registers it again from the receipt |
| Installed apps and receipts | Stay where they are (`~/.local/share/lastdb-apps`, outside the home) |
| `programs/`, `current`, `previous`, `upgrade/` | Inside the home. The new home gets its own from `lastdb service install` (below). Copy only `upgrade/config.toml` |
| Sockets, `ops-history/`, `log-sync/`, `*.restore`, `local/alt-keys/` | Made again or dropped. The old alternate-key sidecar is not read by the new build |
| Other databases | None: the owner's home holds only the default database (registry: 0 owned, 0 received). The script copies only the default database and `plan` prints a warning if another exists |
| Records with an inline file | Older format-15 builds did not return inline bytes on read (modern format-16 reads return `inline_file.data` base64 alongside the record). The format-15 migration script stops if any source record holds an inline file |
| Schema retention (TTL) | Not copied. Written records get a new write time |

## Order (the old node is the source of truth until step 9)

Variables: `OLD=$HOME/.lastdb`, `NEW=$HOME/.lastdb-f16` (keep the path short: socket paths hold at most 103
bytes), `FILES=$HOME/.local/share/lastdb-copied-files`, `BIN=<unpacked main-build folder with lastdb and lastdbd>`,
`SRC=$OLD/data/folddb.sock`, `DST=$NEW/folddb.sock`. Evidence outside Git.

1. Before the day: obtain the main build (the nightly of a main commit that holds this runbook; verify
   its sums and signature as `lastdb upgrade` does). Do the socket fixes below. Restore the old home's cloud
   backup into a scratch folder on another machine with the old build (proves the fallback).
2. Pre-check, read-only, by the coordinator, any time before the day:
   `home_copy.py precheck --source-socket $SRC`. It prints, for each schema that holds one, the records with a file
   and the records with an inline file, then totals. Exit 1 if any record has an inline file (the copy cannot carry
   it): STOP and decide. Files are carried (`FILES`).
   Hold the updater only for the copy window (step 7 to step 10): in `$OLD/upgrade/config.toml` set `auto = "off"`
   at the start of the window and put it back in step 10. The old build does not need the hold for the format:
   `lastdb upgrade` of the owner's build (b2d0bf971, `upgrade/checks.rs` `check_home_format`) reads
   `<home>/data/laststore-pack-node-v1` and refuses a candidate whose `lastdbd --accepted-home-format` prints other
   bytes ("this build opens a different home format than this home holds. A release with a new home format is never
   an upgrade"). A format-16 build prints `format=16...`, the home holds `format=15...`, so a format-16 nightly is
   refused at the check and the old build keeps serving. The hold only keeps an update from restarting the node
   during the window.
3. (Reserved: the plan runs in step 6, when both nodes are up.)
4. `mkdir -m 700 $NEW $FILES`; `cp -p $OLD/identity.key $NEW/`; copy `$OLD/upgrade/config.toml` later (step 10).
5. Start the new node by hand, with no cloud credentials:
   `env -u LASTDB_HOME -u LASTDB_SOCKET_PATH $BIN/lastdbd --data-dir $NEW &`. Check
   `curl --unix-socket $DST http://localhost/api/version` says API 51 and `lastdb status`-style health is ok.
   The old node still answers on `$SRC`.
6. `home_copy.py plan --source-socket $SRC --target-socket $DST`: schema and record counts; the list of other
   databases must be empty.
7. Quiet the writers: stop the app launchers and agents (audit list below). Read `lastdb ops` twice 60 s
   apart: the write counts do not move.
8. `home_copy.py copy --source-socket $SRC --target-socket $DST --files-dir $FILES --report $W/copy.json`,
   then `home_copy.py verify ...` (key sets, every record, marked fields). Exit 0 both. A difference: delete
   `$NEW` after stopping the new node and redo from step 4; the old home is untouched. Also read a sample
   by hand and `lastdb admin alternate-keys check` on the new node.
9. Stop the new node (SIGTERM, wait for exit). Boot out the old job
   (`launchctl bootout gui/$(id -u)/<service-label>`, e.g. `com.edgevector.lastdbd`); wait for the old daemon to exit.
   `mv $OLD $OLD-f15; mv $NEW $OLD`. Move the old job's plist aside (install refuses an existing one).
10. `cp -p $OLD-f15/upgrade/config.toml` into `$OLD/upgrade/` after setting `service_label` to the old label
    and `auto` back to `apply` (the window stays 02:00-05:00). Then, from `$BIN`, `./lastdb service install`.
    It stages `programs/<version>`, links `current`, writes the job, starts the service, waits for
    `/health`, links `~/.local/bin/lastdb` and installs the hourly update check. This is the supported
    way to make the build current in a home; later nightlies go through `lastdb upgrade` as before.
11. `lastdb app install <app>` for the 16 apps (registry online); `jq -S . app-grants.json` of the new home
    equals the old one. Restart the writers and run each app's own check. Check the new `lastdb status`.
12. Cloud (see below): connect with `lastdb backup connect --existing ...`, watch `lastdb status` until the
    first snapshot is published; restore it on a scratch home from the phrase and compare counts.
13. Keep `$OLD-f15` and `FILES` until the owner retires them.

Rollback: before step 9, stop the new node and delete `$NEW`; nothing else changed. After step 9: bootout the
new job, `mv $OLD $OLD-f16; mv $OLD-f15 $OLD`, put the old plist back, bootstrap it, set `auto` as it was.
Writes made on the new home after step 9 are not in the old one: run `home_copy.py verify` with the roles
reversed to list them before going back.

## The socket path moves (audit 2026-12-01)

Old `~/.lastdb/data/{folddb.sock,apps.sock,app-grants.json}`; new `~/.lastdb/{folddb.sock,apps.sock,app-grants.json}`.
Apps launched by `lastdb` get `LASTDB_SOCKET_PATH`; running ones keep the old value: restart them. Fix
before the day (outside this repo): routines daemon, routines-web, routines-freeze-watch (`routines/src/status-client.ts:51`),
remote-rad-telegram and remote-learn (`remote/src/lastdb.ts:91`), lastcorp (`src/lastdb.rs:99`), the memory
guard and load-collector (host-ops), ops-terminal (`server.ts:407`), `lastdb-dev`. Unused ones (kanban,
situations, lastdb-disk, lastgit, safe-upgrade script) stay broken. Also update the docs and instructions
the audit lists (`~/.claude/CLAUDE.md`, `config/unified-failure-review.toml:1403`).

## Cloud: what the new home does on first start (PROVEN on CI, and it is a blocker)

The proof is `home_copy_proof.py`, part C (the `upgrade` job): the owner's build backs up a home to the reference
relay (a snapshot and a tail, old sealing), the data is copied to a new home with the same identity, and the build
under test starts on it with the same relay and account. Observed (run 46760762903, log lines `C1` to `C6`):

- The new node starts and serves at once (0.2 s) and its records equal the old node's.
- It does not replay the old streams and it does not refuse to start. It marks the database behind
  (`catch_up` phase `behind`: "the relay holds no snapshot of this database", because the old snapshot is on the
  old snapshot stream) and keeps that mark.
- It never uploads. Its status error is: `cannot publish an initial snapshot: the relay already holds device
  streams for this personal database` (`snapshot_entry.rs`, `require_empty_for_first`). Spool head 0, acknowledged 0,
  `snapshot_required` true, after 60 s and again on every turn.
- The old backup on the relay is left as it was (same streams). A restore from the phrase alone fails with
  `relay log/read HTTP 410 Gone trimmed`: the relay holds only the old-sealed backup, none of the new home.

So with the old backup present, the new home cannot back itself up. The first-snapshot guard counts the old
device and snapshot streams as data. No call a node or this repo offers removes them: `log.trim` leaves the stream
heads, `lastdb cloud reclaim` drops files, and LastDB Cloud `manage/delete` erases the logs but tombstones the database
id, which is derived from the same identity. What is missing is one of: (a) a LastDB Cloud/relay operation that erases
the old streams of this database and lets the same id be used again, or (b) a product change that lets the first
snapshot go over streams this node cannot open. Neither exists. The runbook cannot be run to the end until the
owner picks one; steps 1 to 11 are not affected (the new home works with no relay).

When a way exists and the new home publishes, the sweep drops every relay file the new snapshot and later
entries do not name: the old backup is then gone from the relay. The fallback is the old home folder
(`$OLD-f15`) and the scratch restore of step 1. Do not delete `$OLD-f15` before the new home's first snapshot is
published and a restore of it matches (step 12).

## To decide (owner), before the day

1. Cloud (blocker, proven above): how the old streams of the default database leave the relay, or the first-snapshot guard changes.
2. The day, and who stops the writers (step 7).
3. `FILES` stays forever (records name those paths); where it lives.
4. Schema retention (TTL) and write times restart for copied records.
5. Which job label the new service uses (the old one, as written above, or `com.edgevector.lastdbd`).
6. When the old home `$OLD-f15` and the old relay backup are retired.

## Checklist for the coordinator

- [ ] Main build obtained and verified; socket fixes merged; old backup restored on a scratch machine
- [ ] `precheck` read-only: no inline files, file count known
- [ ] `$NEW` made, `identity.key` copied, new node up on `$DST`, API 51
- [ ] `plan` counts match; `auto = "off"` set for the window
- [ ] Writers stopped; `lastdb ops` write counts still
- [ ] `copy` exit 0; `verify` exit 0; sample reads; alternate-keys check clean
- [ ] Both nodes stopped; homes swapped; old plist aside
- [ ] `lastdb service install` ok; `lastdb status` healthy; `auto` back to `apply`
- [ ] 16 apps reinstalled; grants equal; each app's check passes; writers restarted
- [ ] Cloud connected; first snapshot published; scratch restore matches counts
- [ ] `$OLD-f15`, `FILES` kept; owner told what is left to retire

## Measured

CI, macOS arm64 runner, `upgrade` job of `log-sync-proofs.yml` (run 46755365397): source the owner's build
`0.1.0-nightly.20261201.gb2d0bf971` (API 50), target the build under test (API 51), 20,000 synthetic records in
108 schemas (6,200 records of 2 to 20 KiB text in the largest, 20 files). Copy 15.3 s (about 1,310 records/s);
verify 9.6 s; a second copy wrote nothing. The real home may be slower (real disk, apps running); plan the
window at minutes, not seconds, and the app reinstalls and checks as the longer part.
