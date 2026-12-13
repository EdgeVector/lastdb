# One-time move of a pre-strict home

Delete this folder once no home runs a pre-strict build. Decision:
`decision-2026-12-12-first-strict-move-one-time-local-script`.

A pre-strict build (API below 57, for example `0.1.0-nightly.20261211.gf42f42d8d`) cannot move to a
strict build with `lastdb upgrade`, and the strict `lastdb home copy` cannot read it. Follow
[docs/home-format-change.md](../../docs/home-format-change.md) with one change: wherever that page runs
`"$BIN/lastdb" home <mode> ...`, run this script with the same arguments instead.

```sh
for f in one-time/strict_move.py one-time/strict_move_reads.py one-time/strict_move_apps.py app_namespace.py app_namespace.json; do curl -fsSLO "https://raw.githubusercontent.com/EdgeVector/lastdb/main/scripts/$f"; done
python3 strict_move.py plan   --source-socket "$SRC" --target-socket "$DST"
python3 strict_move.py copy   --source-socket "$SRC" --target-socket "$DST" --files-dir "$FILES"
python3 strict_move.py verify --source-socket "$SRC" --target-socket "$DST"
python3 strict_move.py apps
```

- `$BIN` is the strict build you move to (home format 20; no home stops at format 17, 18 or 19); `$SRC` is your running node's socket (`lastdb status`); the rest
  is as that page says. The script needs only `python3` (standard library); keep the five files in one folder.
- The script reads the old node and never writes it. It refuses a source that is already strict, and a
  target that is not.
- Before the swap, run `python3 strict_move.py apps --check`, then `python3 strict_move.py apps`. The apps folder
  (`$LASTDB_APPS_ROOT`, default `~/.local/share/lastdb-apps`) is outside the home, so the copy does not move it.
  A pre-strict CLI wrote an account-only `<env>:<account>` key in `private-lists.json` beside the per-app
  `<env>:<account>:<app>` keys, and a strict CLI refuses the whole file for it. The step drops such a key when a
  per-app key names the same list, keeps the old file as `private-lists.json.pre-strict`, and stops without a change
  when a key has no per-app twin. It also names any install receipt a strict CLI cannot read (reinstall that app).
  The old build reads the tidied file as before.
- After the swap (step 9 of that page), install each app at the app API reported by `$BIN`:
  `lastdb app status` lists them, and `lastdb app install <app>` installs the newest listing. An app without a
  listing for that app API does not register on the new build.
- Your cloud backup moves as the "LastDB Cloud" section of that page says.

Proven in CI (log-sync-proofs) on every change to this folder: `scripts/operations/home_copy_proof.py` (job
log-sync-proofs, step "The owner's build is copied ...") seeds the pinned pre-strict nightly with synthetic data and
runs this script into the build under test: every database, schema shape, record and file copied, verify equal, a
second copy writes nothing, equal again after a restart of the target, and the `apps` step on a synthetic apps folder.
