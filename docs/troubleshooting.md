# Troubleshooting

The first errors a new app developer hits, and what to do. Messages are quoted
as the tools print them, so you can search this page for the text you see.
Check [Known issues](known-issues.md) first. If neither page helps, open an
[issue](https://github.com/EdgeVector/lastdb/issues/new/choose) with the
command, the exact output, and `lastdb --version`. Leave out record data, keys
and tokens.

## Cloud recovery and deletion

Run `lastdb cloud databases` on the connected home. Verify the account
and relay before using an ID. If `LASTDB_ENV` conflicts with the saved
connection, clear the override or select the home you intended.

A scheduled database is recoverable until cleanup starts. The original home
or a recovered home connected to the same account can cancel with
`lastdb cloud databases --cancel-delete ID`. A billing deadline is separate.
Once retirement starts, that ID cannot be reused. Other owned databases
can still be restored from the phrase even if Personal was retired.

## Setup

### `lastdb setup` fails

`lastdb setup --non-interactive --json` exits nonzero when it stops.
`error.stage` names the step and `error.detail` says why. Fix that, then repeat
the same command. Setup is safe to repeat, and a running database is reused.

### An app needs another app

Setup and `lastdb app install` install or change the apps it depends on
automatically. There is nothing to approve. Add `--exclude-app <app>` to refuse
one app anywhere in the plan; the command then fails if the app needs it.
`--accept-dependency-plan` was removed; a script that still passes it gets an
`unexpected argument` error. Drop the flag.

### The machine is not an Apple Silicon Mac

LastDB alpha runs on Apple Silicon macOS only. There is no build for Intel
Macs, Linux or Windows.

## The dev node (`lastdb dev`)

`lastdb dev up` starts isolated local nodes and needs no account.

| You see | What to do |
|---|---|
| `no session here; use lastdb dev up` | Run `lastdb dev up` from your app checkout first. |
| `owner is offline` (the node name is in the message) | The session is stopped. Run `lastdb dev up`. It resumes the same data. |
| `exec needs a command` | Put the command after `--`: `lastdb dev exec owner -- <command>`. |
| `a dev session never uses the prod relay; use --env dev` | Use `--env dev`, or leave `--env` off for a local relay. |
| `select a fresh --session for a different preset` (or `... for a different relay`) | A session keeps its preset and relay. Pass a new `--session <name>`, or run `lastdb dev down --delete` and start again. |
| `session names use 1–32 letters, digits, hyphens or underscores` | Rename the `--session` value. |
| `node home ... exceeds the 103-byte Unix sockaddr_un sun_path limit` | Unix socket paths have a short limit. Use a shorter checkout path or a shorter `XDG_STATE_HOME`. |
| `<node> did not become ready; see .../process.log` or `<node> exited; see ...` | Read the log tail printed under the message. Then run `lastdb dev down` and `lastdb dev up`. |
| `<node> is still stopping (PID ...)` | Wait a minute and run `lastdb dev down` again. |

If `lastdb dev up` fails on the first run, check that Python 3 and Bun 1.2 or
newer are on your `PATH` (`python3 --version`, `bun --version`).

## `lastdb dev install`

`lastdb dev install owner .` installs the manifest in the current checkout on a
running dev node.

| You see | What to do |
|---|---|
| `<dir> holds no lastdb-app.json` | Run it from the app root, or pass the checkout path. |
| `invalid app id <id>` | `app_id` in `lastdb-app.json` must be a valid app ID (1 to 40 lowercase letters, digits or hyphens; `owner` is reserved). |
| `<app> is not installed on <node>; run lastdb dev install <node> <checkout>` | You ran `dev exec --as-app` before installing. Install first. |
| `owner is offline` | Run `lastdb dev up`. |

After you change `lastdb-app.json` (a new schema field, for example), run
`lastdb dev install owner .` again before rerunning the app.

## `lastdb dev check`

`lastdb dev check --json` runs the manifest's `prepare`, `post_install` and
`probe` steps on a disposable node and reports the stage that failed.

| You see | What to do |
|---|---|
| `run lastdb dev check from a directory containing lastdb-app.json` | Change to the app root. |
| `app dev-install failed: <detail>` | The manifest or grant is wrong. The last stderr line of the install is in `<detail>`. Fix it and rerun. |
| `step <n> (<command>) exited <code>; expected <codes>` | Your `prepare` or `probe` command failed. Run that command by hand in the checkout to see the full output. |
| `step <n> (<command>) timed out after <ms> ms` | Raise `timeout_ms` for that step in the manifest, or fix the command that hangs. |
| `the app id changed during prepare` | A step rewrote `lastdb-app.json`. Steps must not edit the manifest. |
| `... exited or did not become ready; see stderr` | The temporary node did not start in 60 seconds. Retry. If it repeats, open an issue. |

## Publishing an app

`lastdb app publish` signs your listing and submits it to the App Registry.
Try `--dry-run --json` first: it validates locally and needs no account. Run
`lastdb app publish --manifest lastdb-app.json --channel next --check --json` to
see the signing and publication prerequisites without uploading anything
(when `lastdb app publish --help` lists `--check`).

| You see | What to do |
|---|---|
| `this app checkout is not a Git repository: run git init, commit the app, and add an HTTPS GitHub origin ending in .git before publishing` | Run `git init`, commit, and `git remote add origin https://github.com/<owner>/<repo>.git`. |
| `use lastdb-app.json at the Git root` | Keep `lastdb-app.json` at the top of the repository. |
| `publish requires a clean git checkout` | Commit or stash every change (`git status --porcelain` must print nothing). The listing names the exact commit. |
| `origin must be an https://github.com/owner/repo.git URL (a public or private repository)` | `origin` must be an HTTPS `github.com` URL that ends in `.git`. The repository can be private. SSH URLs (`git@github.com:...`) are refused. Fix it with `git remote set-url origin https://github.com/<owner>/<repo>.git`. |
| `version must be valid SemVer: ...` or `version must be a non-empty SemVer string without surrounding whitespace` | Set `version` in `lastdb-app.json` to something like `0.1.0`. |
| `connect the LastDB home to LastDB Cloud, pass --api-key, or set LASTDB_CLOUD_API_KEY` | You need a LastDB Cloud account. See [the account step](#the-lastdb-cloud-account-step). |
| `active paid cloud subscription required — run 'lastdb cloud payment checkout' first` | Publishing needs an active paid subscription. Run `lastdb cloud payment checkout`. |
| `no saved cloud credentials — run 'lastdb --data-dir <home> cloud connect --env prod' first` | Run `lastdb cloud connect --env prod` on the home you publish from. |
| `cloud API key was rejected (HTTP 401) — reconnect this home with 'lastdb cloud connect'` | Run `lastdb cloud connect` again. |
| `saved home credentials belong to dev, but request targets prod` (or the reverse) | The home is connected to one environment and you asked for the other. Pass the matching `--env`, or use an API key for the target environment. |
| `<app> <version> already identifies another commit; choose a new version in lastdb-app.json` | A published `(app, version)` pair never changes. Raise `version`, commit, publish again. |
| `<app> is registered to a different publisher key ...` | Another key owns this `app_id`. Pick a different `app_id`, or publish from the home that first published it. |
| `source archive (<n> bytes) exceeds 5 MiB registry limit` | Remove large files from the repository, or keep them out of the commit. The archive is `git archive` of `HEAD`. |
| `publish check failed: <n> check(s) did not pass` | Read the failed stages in the `--check` output. |

### The LastDB Cloud account step

Publishing to the real registry needs a LastDB Cloud account on the home that
signs the listing. Local `lastdb dev` work and `--dry-run` need none.

1. `lastdb cloud connect --env prod` connects the home to your account.
2. `lastdb cloud payment checkout` starts the subscription that publishing needs.
3. Run `lastdb app publish` from that home. You need no AWS or storage
   credentials.

For CI, create a publish key once on the connected home with
`lastdb app publish-key create --app <app_id>`, store the `lastdb_pub_v1_...`
token as `LASTDB_PUBLISH_KEY`, and publish without a running node.

## Installing an app

```sh
lastdb app list
lastdb app install <app>                    # shows the plan
lastdb app install <app> --accept-install   # approves it
```

| You see | What to do |
|---|---|
| `review install instructions and repeat with --accept-install` | Normal for a first install. Without a terminal, the first install of an app prints its plan and waits. Read it, then repeat with `--accept-install`. Upgrades of installed apps never wait. |
| `release <version> of '<app>' is held after a rollback` | That release failed a check and was rolled back. Wait for a newer release, or retry it with `lastdb app install <app> --accept-install`. |
| `unexpected argument '--accept-install'` on `lastdb app upgrade` | Removed. Upgrades of installed apps apply automatically; drop the flag. |
| `No app named '<app>' in the registry (channel <channel>)` | The registry lists no release of that app for your channel and environment. The command exits with status 3, so a script can tell this from a network or registry failure (status 1). Check the name with `lastdb app list`, and add `--channel next` or `--env dev` if that is where it was published. |
| `publisher key of '<app>' changed from <old> to <new>; to accept the new key, run: lastdb app upgrade <app> --accept-publisher <new>` | See below. |
| `--accept-publisher takes exactly one app` | Name one app. `--accept-publisher` does not work with several apps or with `--all`. |
| `--accept-publisher <key> is not the publisher key of the listing of '<app>', which is <key2>; nothing was changed` | The key you passed is not the listing's current key. Copy `<key2>` from the message. |

### What `--accept-publisher` means

Each installed app remembers the key of the publisher it came from. If a later
release is signed by a different key, `lastdb app install` and `lastdb app upgrade`
stop instead of installing it. A publisher who rotates their key with
`lastdb app rotate-key` leaves a signed chain that links the old and new keys, and
then you see no prompt. When there is no such chain, you see the
`publisher key of '<app>' changed` error, and `lastdb app status` marks the app
with `publisher key changed`.

`--accept-publisher <new-key>` says you trust this new key for this one app.
Pass it only after you have checked with the publisher that the change is
intended. It is not asked on a first install, and it is never read from the
environment. The value must equal the key in the listing; the command prints
that key in the error.

## Cloud sync status

`lastdb status` shows the connection on a `Cloud sync:` line.

| You see | What it means |
|---|---|
| no `Cloud sync:` line | The home has never been connected. Local use works. Run `lastdb cloud connect --env prod` to back up and sync. |
| `Cloud sync: connected (prod)` | Syncing. |
| `Cloud sync: connected (prod, local capture pending restart)` | Connected. Local capture starts after the daemon restarts. |
| `Cloud sync: off` | Background transfers and billing reminders are off for this home. Run `lastdb cloud sync on` to resume. |
| `Cloud sync: disconnected` | Credentials are saved but the connection is down. If an `error:` follows, read it. Run `lastdb cloud connect` again. |
| `Cloud sync: ... — payment hold: Payment failed.` | Uploads and downloads are paused. The owner can run `lastdb cloud payment portal` to pay, or `lastdb cloud payment checkout` if the subscription ended. Then run `lastdb cloud payment status`. LastDB automatically retries while sync is on. After 30 days of continuous verified nonpayment, cloud copies may be permanently deleted. Local copies remain. Run `lastdb cloud sync off` to work locally without reminders. This leaves the subscription and any deletion deadline in place. To also manage billing, use `lastdb cloud sync off --manage-subscription` and complete cancellation in the portal. |
| `Cloud sync: ... — payment hold: active paid cloud subscription required — run 'lastdb cloud payment checkout' first` | The subscription lapsed or never started. Run `lastdb cloud payment checkout`. |
| `Cloud sync: STOPPED — free months ended` | The free months ended with no card. Uploads and downloads are paused, and the line or the warning above it gives the date from which cloud copies may be permanently deleted. Run `lastdb cloud payment checkout`, then `lastdb cloud payment status`. See [After the free months end](payment.md#after-the-free-months-end). |
| `Free months end: <date>. To keep syncing after that, keep a card on file: 'lastdb cloud payment portal'.` | The home is in a free period that ends on that date (UTC). See [Free months](payment.md#free-months). |
| `Cloud sync: ... — error: <message>` | The last sync attempt failed. The message says why. |
| `Snapshot: none yet, the first snapshot of this home is in progress` | The first upload is running. Wait. |
| `Snapshot blocked: <message>` | The relay refused the upload. The message names the reason. |

`service_timeout`, `node did not respond within ...ms` and `too many concurrent
reads` mean the node is busy, not down. Retry the read. Do not restart the
daemon. `lastdb ops` names the busiest callers.

## Still stuck

For account, billing, data or privacy questions, email support@lastdb.com.

Open an [issue](https://github.com/EdgeVector/lastdb/issues/new/choose) and
include `lastdb --version`, the `Channel:` line of `lastdb upgrade --status`,
the failing command, and its exact output.
