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
| Records with an inline file | Not copyable: a read gives only the checksum. The script stops at the first one. If there are any: STOP |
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
   (`launchctl bootout gui/$(id -u)/com.tomtang.lastdbd-primary-506`); wait for the old daemon to exit.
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

## Cloud: the old backup is cleared first (PROVEN on the Exemem DEV relay)

Observed on CI (`home_copy_proof.py` part C, run 46760762903): a new home with the same identity, started with the
relay and the account while the old backup is still on the relay, is refused its first snapshot (`cannot publish an
initial snapshot: the relay already holds device streams for this personal database`, `snapshot_entry.rs`
`require_empty_for_first`), marks the database behind (`restore-pending`), and a restore from the phrase fails
(`log/read` 410 `trimmed`). No relay route removes the old streams (`log.trim` leaves stream heads, `lastdb backup
reclaim` drops files). The relay code of exemem-infra has no `manage/delete` route and writes no tombstone for a
database id: the old backup is only rows of one DynamoDB partition and objects under one B2 prefix.

The fix is a one-time operator command in the private repo EdgeVector/exemem-infra,
`scripts/deploy/clear_personal_database_backup.py` (PR on that repo). It removes every row and every object version of
ONE database id of ONE account, releases the bytes those rows were charged for, writes no marker, and touches no other
database or account row. `home_copy_clear_proof.py` (this branch) proves the whole sequence on the DEV relay with
a throwaway account and synthetic data, on a macOS arm64 machine with DEV AWS access and scratch homes
(`--order clear-first` is the order of the day; `--order refuse-first` shows what happens if the new home met the old
backup before the clear).

On the day, order of step 12 (the new home is NOT connected to the relay until the clear is done):

1. New home stopped (step 9 done), `lastdb backup connect` not yet run on it. The old home may run or not.
2. Ids, no secret: the database id is the default database of the old or new home (`lastdb status`, the line
   `Database <64 hex> (default)`; the same id on both homes). The account id: `lastdb cloud payment status --json`
   on the old home (`account_id`, 32 hex).
3. PROD credentials of the Exemem AWS account (the operator user or role that can read the NativeBackup function
   configuration and its B2 secret, and write the mutation-log and billing tables), in `us-east-1`.
4. Dry run (read-only, counts only): `python3 scripts/deploy/clear_personal_database_backup.py --env prod
   --account $ACCOUNT --database $DATABASE`. It prints `streams: N` and `objects: M`.
5. Apply, with exactly those numbers: `... --apply --i-am-the-coordinator-and-the-owner-approved
   --expect-streams N --expect-objects M`. It ends with `verified: no row and no object of the database remains`.
   Run it again (same line): `nothing to clear`, exit 0.
6. `lastdb backup connect --existing --env prod --api-key-stdin --expected-user-hash $ACCOUNT` on the new home, start
   it with the relay. It publishes birth and its first snapshot by itself (DEV: 20 to 36 s for 1 to 7 MB). Read
   `lastdb status` (`Cloud sync: connected`, `Snapshot:` a time), restore on a scratch home with
   `lastdb backup restore --recovery-phrase-stdin --into <dir>` and compare counts (`home_copy.py verify`).

If the new home already met the old backup (it is marked behind and the status error names the refused snapshot):
stop its node, run steps 4 and 5, remove the mark `<home>/log-sync/<database id>/restore-pending` (a local file of
the new home), start the node, and run `lastdb backup snapshot --wait` (the node no longer asks for its first snapshot
by itself after the mark is gone: `snapshot_required` is false, spool 0 of 0).

Irreversible: the old backup is gone from the relay. The old home folder `$OLD-f15` stays; do not delete it until the
new home's first snapshot is published and a scratch restore of it matches (step 12).

## To decide (owner), before the day

1. Cloud: the clear command above runs once on PROD on the day, by the coordinator (owner approved 2026-12-01).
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
