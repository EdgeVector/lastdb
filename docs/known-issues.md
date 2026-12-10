# Known issues

Current problems an app developer on the **stable** channel can hit, with a
workaround for each. For error messages and first-run problems, see
[Troubleshooting](troubleshooting.md). If your problem is not listed, open an
[issue](https://github.com/EdgeVector/lastdb/issues/new/choose).

## Platform and install

### Only Apple Silicon Macs are supported

Intel Macs, Linux and Windows are not supported in the alpha. There is no
build for them, so there is nothing to work around. Use an Apple Silicon Mac.

### A release with a new home format refuses to upgrade

**Symptom:** `lastdb upgrade` says `this build opens a different home format
than this home holds. A release with a new home format is never an upgrade.`

**What it means:** LastDB never converts a home in place. Your current build
keeps serving your data, unchanged.

**Workaround:** Stay on your current build. When you want the new release, copy
your data once into a new home. See
[Move your home to a new home format](home-format-change.md).

### Nightly builds change every day

Stay on the stable channel (`lastdb upgrade --status` shows `Channel: stable`).
A nightly build can have bugs that stable does not, and its home format can
differ from stable's.

## Local development

### `lastdb dev up --preset org --env dev` can stop when the second member accepts a shared database

**Symptom:** the org preset against LastDB Cloud DEV stops at the database
accept step with `POST /v1/x/databases returned HTTP 404` and a message that the
database is not open on this node.

**Workaround:** Use the default single-node preset (`lastdb dev up`) for app
development. If you need the org preset, open an issue with your
`lastdb --version` and the full output.

### `lastdb dev status --json` can report `database: null` for a single-node session

The top-level `database` field is `null` when the session has one node. Read the
per-node entries instead.

### A dev session directory path that is too long

**Symptom:** `node home ... exceeds the 103-byte Unix sockaddr_un sun_path
limit`. Unix sockets have a short path limit, so deeply nested checkouts or
`XDG_STATE_HOME` values fail.

**Workaround:** Set a shorter `XDG_STATE_HOME`, or use a shorter checkout path.

## Sync and sharing

### Shared databases can take tens of seconds to settle a change

An active shared database checks LastDB Cloud for new entries about every 30
seconds. A proposal or write from another member can take around 40 seconds to
appear. Do not build a UI that waits for a result in under a minute; show a
pending state and read again.

### Cloud sync needs a connected account and an active paid subscription

A home that has not run `lastdb cloud connect` does not sync or back up to
LastDB Cloud. A connected home without an active subscription shows
`payment hold` in `lastdb status`. Local development with `lastdb dev up` needs
no account.

## Diagnosing

### The daemon error log has little text

Lines in the daemon's error log (`lastdbd.err.log`, under
`/opt/homebrew/var/log/lastdb/` for a Homebrew install) carry only a timestamp,
a severity and a category. They have no message text, so a failed daemon start
or stop is hard to explain from the log alone. Run `lastdb status` and
`lastdb ops` and include both in a bug report. A `service_timeout` means the
node is busy, not down.

## Publishing

### A publish needs a public GitHub `origin` and a paid account

`lastdb app publish` refuses a checkout that is not a clean Git repository with
an HTTPS `https://github.com/<owner>/<repo>.git` `origin`, and it needs a
LastDB Cloud account with an active subscription. Neither can be skipped. See
[Troubleshooting: publishing](troubleshooting.md#publishing-an-app).

### A published version cannot be changed

Every `(app_id, app_version)` pair is immutable once published. To fix a
release, raise `version` in `lastdb-app.json`, commit, and publish again.
