# Move your home to a new home format

LastDB never converts a home in place, and no build reads two home formats.

Most releases never need this page. Each store of a home has a marker,
`databases/<id>/data/home-format`, with two numbers:

```
writer=40
min_reader=40
```

`writer` is the newest home format that wrote the home, and `min_reader` is the
oldest home format that may open it. A build opens the home when its own home
format is at least `min_reader`, and on open it raises the two numbers to its
own, never lowering either. A release that only adds to what a home stores
raises `writer` alone: `lastdb upgrade` installs it as usual, and a rollback to
the older build still opens the home. Only a change that an older build would
misread raises `min_reader`. That is the SQLite read and write version rule.
`lastdbd --accepted-home-format` prints a build's home format and its minimum
reader (`format=40` then `min_reader=40`). `lastdb upgrade` refuses a build whose
format is below the `min_reader` of any store of the home:

```
this home needs home format 41 or newer and this build is home format 40; it would misread the home, so it is refused and this home is unchanged
```

It also refuses a build whose published `min_reader` is above a store's `writer`
(that home still holds the older shape; a raise of the minimum reader is never an
in-place upgrade):

```
this build stores home format 40 or newer and this home is home format 39; a release that raises the minimum reader is never an upgrade. Copy this home once into a new home with `lastdb home` of the new build: https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md
```

A home whose marker is the single `format=<n>` line of home format 32 or
older is a home of another format: no build of format 33 or later opens it, and
`lastdb upgrade` refuses to move it. When a release raises the home format past
what your home can open this way, you copy your data once into a new home: the old
build keeps running on the old home, the new build runs on a new home, and
`lastdb home` reads one and writes the other through their normal sockets.

`lastdb upgrade` of a home format 32 build says this when it refuses such a release:

```
this build opens a different home format than this home holds. A release with a new home format is never an upgrade.
```

A home of the old protocol (home format 16: stable 0.23.104 and the nightlies of 2026-12-11)
moves to a build of the unified protocol with the one-time script in
[scripts/one-time](../scripts/one-time/README.md), which runs where the steps below run `lastdb home`.
That move gives every database a new id, writes an id map, and erases no cloud backup:
the "LastDB Cloud" section below does not apply to it (see that README).

Keep all copied People schemas and records. The one-time script remaps live app, setup and circle links
to verified new database ids and preserves contacts and sharing history. Review membership and re-share
manually. See [People and sharing](../scripts/one-time/README.md#people-and-sharing). After reconnecting,
[snapshot every owned database first and the personal database last](../scripts/one-time/README.md#back-up-the-new-home)
for compatibility with older relays. The signed account directory discovers new backups independently.

The old home is never written. Until the last step you can stop and delete the
new home, and nothing has changed.

## What moves and what does not

| Item | How it moves |
|---|---|
| Schemas, with their marked fields | `lastdb home copy` declares each one on the new home, in the database it belongs to |
| Records of the default database | `lastdb home copy` |
| Every other database this home owns | `lastdb home copy` creates it on the new home under the same name, with the same schemas and records |
| Files of records | `lastdb home copy` places their bytes in `--files-dir`. Records name those paths, so keep that folder |
| Node identity (`identity.key`) | You copy it before the new home first starts (step 3) |
| Installed apps | They stay installed. `lastdb app install <app>` registers each again on the new home (step 9) |
| Databases you joined from someone else | **Not copied.** Their data stays with the publisher. `lastdb home` lists each one and the command to join it again (see [Databases you joined](#databases-you-joined)) |
| Schema expiry settings, write times | Not copied. Copied records get a new write time |
| LastDB Cloud backup | See [LastDB Cloud](#lastdb-cloud) before step 8 |

## Steps

The examples use these names. `~/.lastdb` is the default home.

```sh
OLD="$HOME/.lastdb"
NEW="$HOME/.lastdb-next"
FILES="$HOME/.local/share/lastdb-copied-files"
BIN="$HOME/lastdb-next-build"
```

1. **Get the new build.** Download `lastdb-aarch64-apple-darwin.tar.gz` and
   `SHA256SUMS.txt` from the release on
   [EdgeVector/homebrew-lastdb releases](https://github.com/EdgeVector/homebrew-lastdb/releases),
   check the sum, and unpack it into `$BIN`. Do not run `brew upgrade lastdb`:
   until step 8 the `lastdb` on your PATH must stay the build of the old home,
   and step 8 says how the PATH command moves to the new build.

   ```sh
   mkdir -p "$BIN" && cd "$BIN"
   shasum -a 256 -c SHA256SUMS.txt --ignore-missing
   tar -xzf lastdb-aarch64-apple-darwin.tar.gz
   ```

   The archive holds `lastdb` and `lastdbd`.

2. **Check the old home, read-only.**

   ```sh
   SRC="$(lastdb status --json | jq -r .socket)"
   "$BIN/lastdb" home precheck --source-socket "$SRC"
   ```

   It counts the records that hold a file or an inline file. Exit status 1
   means a record holds an inline file that the old build cannot return; open
   an issue before you go on.

3. **Start the new build on a new home**, with the same identity and no cloud
   connection.

   ```sh
   mkdir -m 700 "$NEW" "$FILES"
   cp -p "$OLD/identity.key" "$NEW/"
   "$BIN/lastdbd" --data-dir "$NEW" > "$NEW.log" 2>&1 &
   DST="$("$BIN/lastdb" --data-dir "$NEW" status --json | jq -r .socket)"
   ```

4. **See what will move.**

   ```sh
   "$BIN/lastdb" home plan --source-socket "$SRC" --target-socket "$DST"
   ```

5. **Stop your apps and agents** so nothing writes to the old home during the copy.

6. **Copy, then verify.**

   ```sh
   "$BIN/lastdb" home copy --source-socket "$SRC" --target-socket "$DST" --files-dir "$FILES"
   "$BIN/lastdb" home verify --source-socket "$SRC" --target-socket "$DST"
   ```

   Both must exit 0. `verify` compares every key, record and inline file. For
   full files it reads the bytes from each node, checks the size against the
   marker and compares SHA-256 digests. A missing or unreadable file stops
   verification and prevents any requested backup erasure. A second
   `copy` writes only what is missing. On a difference, stop the new node,
   delete `$NEW`, and start again at step 3.

7. **Stop both nodes.** Stop the new node with `kill %1` (or the process id
   `jobs -l` prints) and wait for it to exit. Find the old service label with
   `lastdb upgrade --status` (the `Service:` line), stop it, and move its job
   file aside:

   ```sh
   LABEL=<the Service: label>
   launchctl bootout "gui/$(id -u)/$LABEL"
   mv "$HOME/Library/LaunchAgents/$LABEL.plist" "$HOME/Library/LaunchAgents/$LABEL.plist.old-format"
   ```

8. **Swap the homes and install the service from the new build.**

   ```sh
   mv "$OLD" "$OLD-old-format" && mv "$NEW" "$OLD"
   "$BIN/lastdb" service install
   [ "$(lastdb --version)" = "$("$BIN/lastdb" --version)" ] && echo "PATH lastdb is the new build" || echo "PATH lastdb $(command -v lastdb) is NOT the new build"
   "$BIN/lastdb" status
   ```

   `lastdb service install` stages the build in the home (`<home>/current`),
   starts the service and installs the update check. It also points
   `~/.local/bin/lastdb` at `<home>/current/lastdb`. Later releases arrive through
   `lastdb upgrade`, which is the only command that moves `current`, so that
   link follows every later release on its own.

   Which `lastdb` your shell runs depends on your PATH, so the check line compares
   it with `"$BIN/lastdb"`:

   - **The PATH `lastdb` is `~/.local/bin/lastdb`** (it links through the home's
     `current`): `service install` already moved it to the new build. Nothing
     else to do.
   - **The PATH `lastdb` comes from Homebrew** (`command -v lastdb` names
     `$(brew --prefix)/bin`): Homebrew owns that file, and `service install`
     does not touch it. It must be the same version as `$BIN`. If the check
     line says it is not, **do not run `brew upgrade lastdb`**: Homebrew stable
     can still be the old-protocol build (0.23.104), which cannot read the new
     home. Until a stable release of the new build is published, call
     `"$BIN/lastdb"` (or `~/.local/bin/lastdb`) instead of `lastdb`, or put
     `~/.local/bin` before Homebrew on your PATH, or `brew uninstall lastdb`.
     Run `brew upgrade lastdb` only once Homebrew's version equals
     `"$BIN/lastdb" --version`.
   - **`~/.local/bin/lastdb` is a regular file**, not a link: `service install`
     leaves it alone and says so. Replace it with
     `ln -sf "$OLD/current/lastdb" "$HOME/.local/bin/lastdb"`.

   On the real move day the stable release of the new build is cut **before**
   the homes move, so Homebrew already has the new build. This document does
   not authorize cutting that release; that is the owner's call.

9. **Register your apps again** and restart them. `lastdb app status` lists the
   installed apps.

   ```sh
   lastdb app install <app>
   ```

10. **Keep `$OLD-old-format` and `$FILES`.** `$FILES` must stay for good,
    because copied records name the paths inside it. Delete the old home only
    when you no longer need to go back.

## Databases you joined

A database you created is copied: `lastdb home copy` creates it on the new home with the same name, declares
its schemas, and copies its records and files. **Its id on the new home is different.** LastDB makes a
database id at creation, and a copy cannot choose one. Use the name. An app that named a database by id is set
up again on the new home unless the one-time mover remapped the reference (`copy` prints `old id -> new id` for a database with
members, and `database_ids` in the `--report` file lists every one, as a record of the move).

## Databases you shared

People follow a database you own by its id. After the copy they would lose it, so `lastdb home copy`
**refuses** an owned database that has a member (a grant in force) or public read, names it, and exits 1:

```
FAILED database team-notes: it has members (1: 3fa9c01d2b4e) and the copy gets a new database id, so they would lose it. ...
```

Every other database is still copied. To copy a shared database anyway, run the copy again with
`--accept-new-id`. Then, after the swap (step 8), for each such database:

1. Share the new database with each member again from the app you share with (People). That grants
   them access and gives you a new invitation to send.
2. Each member accepts the new invitation in that app. Their old copy of the database stops
   receiving changes.

If `lastdb home` cannot read the members of a database, it refuses that database too, for the same reason.

A database you joined from someone else (an invitation or share link) keeps its data with the publisher, so
`lastdb home` does not copy it. `plan`, `copy` and `verify` print one line for each, for example:

```
NOT COPIED: database team-notes is joined from <publisher key>; its data stays with the publisher. To join it again: accept a new invitation to team-notes from the publisher, in the app you share with
```

After the swap, ask each publisher for a new link and run that command on the new home. The old
home cannot make the link for you.

If any database you own fails to copy, `lastdb home copy` names it, says `INCOMPLETE`, and exits 1.
Fix the cause and run it again: it writes only what is missing. Do not swap the homes until both `copy`
and `verify` exit 0.

## Going back

Before step 8: stop the new node and delete `$NEW`. Nothing else changed.

After step 8: stop the new service (`launchctl bootout "gui/$(id -u)/$LABEL"`),
run `mv "$OLD" "$OLD-new-format" && mv "$OLD-old-format" "$OLD"`, put the old
job file back, run `launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/$LABEL.plist"`,
and reinstall the old build with Homebrew. Records written on the new home
after the swap are not in the old one; run `lastdb home verify` with the two
sockets swapped to list them first.

## LastDB Cloud

A move from home format 16 (the one-time script) skips this section: every database of the new
home has a new id, so its first backup does not meet the old one, and nothing is erased. The old
backup stays in storage. Once Relay v1 retires, a client that requires v1 cannot access that backup through LastDB Cloud.
Keep the local source home and verify a restore from the new backup.

For a move between two later formats: if the old home backs up to LastDB Cloud, the new home takes over that backup
once, after the copy and before it writes anything new:

1. Stop the old home for good (step 8). It must not write to the relay again.
2. Start the new home with its cloud connection (step 9), then run:

   ```bash
   lastdb cloud snapshot --erase-old-backup --wait
   ```

   The new home erases the old home's copy on the relay and publishes its own
   first snapshot. Until you run it, the node reports `cannot publish an initial
   snapshot: the relay already holds device streams for this personal database`.
3. Check `lastdb status`: the `Cloud sync` line shows the new snapshot.

CAUTION: the erase cannot be undone. After it, the old backup is gone; the
recovery phrase restores the new home's backup. Keep the old home folder (see
"Going back") until a restore of the new backup works for you.

The new home speaks relay protocol 5 (`/relay/v5/`). A relay that does not
serve protocol 5 answers `426 upgrade_required` and leaves the old backup unchanged. It applies to the personal
database only: a shared database is never erased this way. If anything stops
you, [open an issue](https://github.com/EdgeVector/lastdb/issues/new/choose).

### Other owned databases and the cloud

The steps above handle the default database. Every other owned database has a new id on the new home, so:

- **New backup.** Each copied database publishes its own first snapshot on the new home. After step 9, run
  `lastdb cloud snapshot --database <name> --wait` for each one and check `lastdb status`. That makes
  sure the database is backed up before you rely on a restore.
- **For legacy recovery clients only.** Once every owned snapshot succeeds, run `lastdb cloud snapshot --wait`
  for the personal database. Keep the new ids in the private `copy` report for explicit restore with
  `lastdb cloud restore ... --database <id>` if the personal snapshot predates the inventory.
- **Erase the old copies.** `--erase-old-backup` on `lastdb home copy` erases the LastDB Cloud copy of each other
  database under its old id. The new home cannot do this (the copy has a new id), so the old node does it, and it
  does it last: after every database is copied and compared record by record. Run it while the old node still runs:

  ```bash
  "$BIN/lastdb" home copy --source-socket "$SRC" --target-socket "$DST" --files-dir "$FILES" \
    --erase-old-backup --report "$HOME/home-copy-report.json"
  ```

  The program prints `ERASED` for each old copy it erased and `KEPT` for each one it did not. `--report` lists
  both (`erased_old_databases`, `kept_old_databases`). An erased database stops syncing on the old node, so it
  cannot be read there any more. The erase cannot be undone; the copy on the new home is the one that remains.
- **A shared database keeps its old copy.** If you copied a database that has members with `--accept-new-id`, its
  old copy is kept, because the members still read it. Remove it after they have moved to the new database.
- **Old nodes and relays.** An old node without erase support refuses with
  `the source node is too old`. If the relay no longer serves that node's protocol, it cannot
  erase the old backup either. The copy is complete in both cases and the old backup remains stored.

Homes with no cloud connection can follow every step above.
