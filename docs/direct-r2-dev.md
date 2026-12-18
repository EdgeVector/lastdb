# Run LastDB with direct R2 sync in DEV

Use a matching DEV CLI and daemon on Apple silicon or 64-bit Linux
(x86 or Arm). From this checkout, with GitHub CLI read access, run
`python3 scripts/dev/fetch_r2.py --into /absolute/new/dev-bin`.
Use the two binaries in that directory for the commands below. The
download can run on a separate machine of the same architecture.
The node itself needs only the usual DEV endpoints and cloud enrollment.

The helper verifies the archive and both binaries from the protected main
build of `direct-r2-mac.yml`. Pass `--run <id>` for an exact build. A
maintainer can publish a fresh pair through the same protected workflow.
The download is available for 30 days. This limit applies to the archive
only. Existing installations and R2 enrollments keep working. The regular
release and PR builds cannot activate direct R2.

1. Create a new private absolute home with
   `lastdb admin backup init --env dev --into <home> --recovery-phrase-out <home>/recovery-phrase.txt`.
   Keep the recovery phrase private and store a protected copy separately.
2. Run `lastdb --data-dir <home> cloud connect --env dev` before first boot.
3. Run `lastdbd --data-dir <home>` and use the normal owner socket.

The daemon selects R2 for a new connected personal DEV database and
remembers the choice across restarts. Use `--sync-mode r2` to explicitly
require it. Existing relay databases continue on the relay. A marked R2
home refuses to start on an incompatible build or connection. Resume an
interrupted publication with the same home.

The DEV service checks the same signed upload permission, eligibility and
quota as file blobs. Only the database owner may publish its private
snapshot. The node discovers the upload destination from the service and
pins it locally. The first upload registers the owner automatically.
No owner review, enrollment file, provider setting or bucket key is needed.

The node registers its signed database creation and uploads immutable
encrypted objects. It announces an individual writer and completed
snapshot through the authenticated API. The service maintains the R2
inventory, `streams` and `latest`. Only the service can replace those
objects. Readers check each signed fact and its binding to the encrypted
data. A collision on a bundle preserves unsent data for reconciliation.

To recover, use `lastdb cloud restore --env dev --sync-mode r2 --into <new-home> --recovery-phrase-stdin` with the
usual fresh destination and phrase on private stdin. The reader verifies
the selected snapshot and reads consecutive files from each stream until
it reaches a genuine miss. It publishes the new home only after confirming
the final positions and stable discovery data.

Before connecting the recovered home, inspect its local contents with
`LASTDB_ENV=dev lastdb --data-dir <new-home> read --restored -`. Supply a normal
key list or keyed read on stdin. Compare keys, records and revisions
with the original database. This command takes the home lock and
starts no sync loop. It refuses enrolled homes and file export.
To make the recovered home another writer, connect it to DEV and start
the daemon as in steps 2 and 3. It joins the same database with a distinct
writer stream. Leave a read-only recovery disconnected.

This mode currently supports a new private default database. Shared
databases, attachment uploads, conversion of relay history, automatic
pruning and production are outside the DEV rollout. The initial snapshot
must fit the bounded genesis protocol. A reader cannot discover an object
beyond an unexpected missing file without an independent writer position.

## Offline staging and earlier one-shot verification

A development build of `lastdbd` with the `direct-r2-dev` feature accepts
`--direct-r2-dev <new-home>`. It runs one bounded upload and recovery.
Regular startup and existing homes keep their normal sync behavior.

Use the Apple silicon artifact from `direct-r2-mac.yml` for offline staging.
For live DEV, the protected infrastructure workflow builds a separate
artifact from an accepted main revision after approval for one run.
Check the reviewed
source revision, run, attempt, archive digest, binary digest and signature.
Keep the binary and homes in a private temporary directory. Do not install
this build over an existing service. The one-shot signing path requires
its own compile-time approval context and is separate from normal R2 mode.

The operator starts the process with a new absolute path directly below a
private canonical `TMPDIR`, a separate temporary `HOME`, `LASTDB_ENV=dev`,
`LASTDB_ISOLATED_COPY=1` and `LASTDB_TELEMETRY=off`. Do not inherit relay
overrides, credentials or proxies. The process locks its new home, takes
the initial snapshot, writes one record through the owner API and stages the
first encrypted bundle. Closing stdin here ends the operation offline.

For live DEV, configure only the isolated admission API at startup. The
operator verifies the protected run against the newly staged owner before
passing the run number, deadline, scope digest, API and R2 account
identifiers, package digest and nonce on private stdin. The daemon checks
the protected build, run and approved digest before signing and again
before publishing. The same operator submits the signed
creation privately and confirms activation for that run and digest. The node
never receives a storage key or operator credentials. Keep working files
private and send no home, binding or signed request to CI.

The node checks the first file is absent, publishes encrypted data using
short-lived upload links and verifies immediate readback. It closes the
writer, restores snapshot 1 into a separate empty home, replays one file,
checks the next file is missing and compares the restored record by key.
An interrupted publication needs reconciliation. Never rerun it blindly.
