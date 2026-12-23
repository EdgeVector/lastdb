# One-time move of a home of the old protocol to the unified protocol

Delete this folder once no home runs a build of the old protocol. Decisions:
`decision-2026-12-12-first-strict-move-one-time-local-script` (a one-time local script) and the unified protocol's
clean slate (every database gets a new id; history is not carried; the old home and its cloud backup stay).

The old build is stable `0.23.104` or nightly `0.1.0-nightly.20261211.gf42f42d8d` (home format 16, API 55, the old
sync protocol). It cannot move to a build of the unified protocol with `lastdb upgrade` (it refuses a home format
change), and the `lastdb home` of the new build cannot read it. This script reads the old node as plain JSON over its
owner socket and never writes it; it writes the new node through its normal calls. Nothing else changes the old home.
Move day is the owner's call.

This is the last move that every later release needs. The new home's marker states a writer format and a minimum
reader format (`writer=` and `min_reader=` lines in `databases/<id>/data/home-format`, see
[docs/home-format-change.md](../../docs/home-format-change.md)): a later release that only adds to what a home stores
raises the writer format and installs with `lastdb upgrade`, and a rollback still opens the home. A move is needed
again only when a release raises the minimum reader format above what the installed build reads.

## Move day

Get the new build into `$BIN` (step 1 of [docs/home-format-change.md](../../docs/home-format-change.md)).
Keep its verified `lastdb-aarch64-apple-darwin.manifest.json` beside the archive. Check that
`source_git_oid` matches the full commit printed by the successful production rehearsal. Use that
commit for every script. In a fresh shell with the old home still running, run one step at a time
and stop at any failure.

```sh
set -eu
OLD="$HOME/.lastdb"; NEW="$HOME/.lastdb-next"; FILES="$HOME/.local/share/lastdb-copied-files"; BIN="$HOME/lastdb-next-build"
manifest="$BIN/lastdb-aarch64-apple-darwin.manifest.json"
revision="$(jq -er '.source_git_oid | select(test("^[0-9a-f]{40}$"))' "$manifest")"
cd "$(mktemp -d)"
for f in one-time/strict_move.py one-time/strict_move_reads.py one-time/strict_move_check.py one-time/strict_move_apps.py app_namespace.py app_namespace.json
do
  curl -fsSLO "https://raw.githubusercontent.com/EdgeVector/lastdb/$revision/scripts/$f"
done
SRC="$(lastdb status --json | jq -r .socket)"
mkdir -m 700 "$NEW" "$FILES"
cp -p "$OLD/identity.key" "$NEW/"
"$BIN/lastdbd" --data-dir "$NEW" > "$NEW.log" 2>&1 &
DST="$("$BIN/lastdb" --data-dir "$NEW" status --json | jq -r .socket)"
python3 strict_move.py precheck --source-socket "$SRC"
python3 strict_move.py plan     --source-socket "$SRC" --target-socket "$DST"
# stop your apps and agents now, so nothing writes to the old home during the copy
python3 strict_move.py copy     --source-socket "$SRC" --target-socket "$DST" --files-dir "$FILES" --id-map "$NEW.id-map.json"
python3 strict_move.py verify   --source-socket "$SRC" --target-socket "$DST"
python3 strict_move.py apps --check
python3 strict_move.py apps
```

`copy` and `verify` must both print `VERIFIED:` and exit 0. Then follow steps 7 to 10 of
[docs/home-format-change.md](../../docs/home-format-change.md) (stop both nodes, swap the folders, install the service
of the new build, install your apps again). Keep the copied [People and sharing](#people-and-sharing) records.
Do not run `brew upgrade lastdb` in step 8 unless Homebrew already offers
the new build: Homebrew stable stays the old build (0.23.104) until the stable release of the new build is cut, and
that build cannot read the new home. Step 8 has a one-line check that the `lastdb` on your PATH is the build in
`$BIN`, and what to do when it is not. Then connect the new home to LastDB Cloud with the same account:
`lastdb cloud connect --existing --env prod --api-key-stdin`. Supply the existing account API key on standard input.

### Back up the new home

For every `owned` entry in the successful id map, run `lastdb cloud snapshot --database <new_id> --wait`.
Wait for each to succeed. The owner directory discovers databases in any snapshot order.
For compatibility with older relays, run `lastdb cloud snapshot --wait` last for the personal
database. Compare `lastdb cloud databases` with the id map on a directory-capable relay. Check `lastdb status`, keep the
id map private, and confirm recovery into a fresh isolated home before retiring anything. Keep the old
home and its backup available until you have verified that every owned database was recovered.

## After move day: retire the route aliases

Since decision-2026-12-15-route-path-version-equals-contract-version a route path carries its
contract version (`/app/v<APP_API_VERSION>/`, `/api/v<API_VERSION>/`). The node still answers the
old unversioned forms (`/app/...`, `/api/...`, `/health`) as aliases, listed with their reasons in
`contracts/lastdb_api/src/route/aliases.rs`. This move uses them: these scripts and the old build
send unversioned paths. Once the primary and the alpha install have both moved, and People, Brain
and the other installed apps run on an SDK that sends versioned paths:

1. Delete every entry of `ROUTE_ALIASES` with its fallback in `lastdb_node/src/bin/lastdb/uds_client.rs`
   (the second try of an `any_build` call) and `resolve_alias` in the router and the ops label.
2. Change the unversioned paths of `scripts/` (operations, benchmarks, release) to the versioned
   prefixes, and delete this folder.
3. `python3 scripts/ci/route_versions.py` must still pass.

## What it does with each kind of database

| Kind | What happens |
|---|---|
| Your personal (default) database | Copied into the new home's personal database. New id. |
| A database you own with no member and no public read | Created on the new home under the same name and copied. New id. |
| A database you own that has members or public read | Refused, named, with each member's key and role; nothing is made for it. Run `plan` and `copy` again with `--accept-new-id` to copy it under its new id, then share it with each member again by hand from the app you share with (the id map lists their keys and roles). Their old copy stops receiving changes. |
| A database you joined from someone else | Not copied: its data stays with its owner. Listed with what to do: accept a new invitation from the owner after the owner moves. |
| A database still restoring on the old home | Refused until the restore finishes there. |

## The id map

Every database gets a new id under the unified rule, so nothing may assume an id is kept. `copy` prints one line per
database (`ID MAP: <name> <old id> -> <new id>`) and writes the file named by `--id-map` (mode 0600):

```json
{
 "kind": "lastdb-home-move-id-map",
 "source_api": 55, "target_api": 72,
 "record_keys": "unchanged: every record keeps its schema name and its key",
 "files": "the same bytes; stored and encrypted again by the new home",
 "databases": [
  {"name": "(default)", "kind": "personal", "old_id": "<64 hex>", "new_id": "<64 hex>", "members": []},
  {"name": "team-notes", "kind": "owned", "old_id": "<64 hex>", "new_id": "<64 hex>",
   "members": [{"node_key": "<64 hex>", "role": "read"}]}
 ],
 "not_copied": [{"name": "shared-with-me", "old_id": "<64 hex>", "kind": "joined", "publisher": "<64 hex>", "action": "..."}]
}
```

A successful `copy` saves the id map. It records each new id and the members to share with again.
A retry uses the same creation key for each owned database, so the new ids stay the same. It writes
only missing records and verifies existing ones too. A failed copy leaves any previous map untouched.

## People and sharing

Keep all copied People data when reinstalling apps. The mover verifies owned databases first. In the
personal database it changes only these live references using the verified old-to-new id pairs.

- `people/DatabaseApp.database_id` keeps the same organization, app and command.
- `people/DatabaseSetup.database_id` keeps the same setup key and readiness flag.
- `people/Circle.links` uses each new database id with the original role. Members and circle names stay intact.

`verify` computes the expected references independently from both nodes and reports `people_records_relinked`.
A missing or ambiguous link, unfinished database creation, or in-flight sharing update stops the move.
Resolve the issue on the source and rerun the copy. A shared database may need `--accept-new-id`
before its links can be copied. Never delete a schema to clear a refusal.

Contacts, sharing proposals, prior policies, and receipts keep their original contents. Proposals and
receipts refer to the original database and grants. Decline stale proposals and request new ones
for the new id. Review the new membership and share again manually. No grant or invitation is replayed.
Check other apps' saved database selections against the id map after reinstalling.

## Checks and refusals

- `copy` and `verify` compare, for every database: every schema (fields, key, marked fields, field types), every
  record by key (fields after relinking, file bytes and metadata, inline file), and count them. Any difference prints
  `NOT VERIFIED`, names it, and exits 1. Do not swap the homes then; stop the new node, delete `$NEW`, start again.
- Authors: the new home signs every copied record, so `created_by` and `updated_by` name the new home's node key. With
  the same `identity.key` that is the key the old home had, so your own records keep their authors. A record that
  another key wrote (a member with write access) now names you; its old authors stay only in the old home, and
  `verify` prints how many such records there are. No caller can set these values.
- LastDB Cloud: the script calls no backup route on either node and erases nothing. There is no `--erase-old-backup`.
  The old backup stays exactly as it is until the owner deletes it; the new home's backup is a new one, under the new
  ids, made when it connects.
- The apps step: the apps folder (`$LASTDB_APPS_ROOT`, default `~/.local/share/lastdb-apps`) is outside the home. A
  pre-strict CLI wrote an account-only `<env>:<account>` key in `private-lists.json`; a newer CLI refuses the file for
  it. The step drops such a key when a per-app key names the same list, keeps the old file as
  `private-lists.json.pre-strict`, and stops without a change when a key has no per-app twin.

## Proven in CI

Every change to this folder runs, in log-sync-proofs (job `upgrade`, macOS):
`scripts/operations/home_move_proof.py` with the stable 0.23.104 and with the pinned nightly as the old build, on a
reference relay; and `scripts/operations/home_copy_proof.py` (20,000 records of the owner's size). LastDB Cloud
(lastdb-infra, `dev-frame-relay-proof.yml` job `home-move`) runs `home_move_proof.py --relay-url` against DEV daily
and before each PROD deploy. The old home stays offline. The new home backs up to DEV. A fresh home restores
from the phrase alone and the proof compares every database with the offline source. Keep the old local home.
Retiring Relay v1 leaves its stored data in place, but the old client can no longer restore it through that route.
