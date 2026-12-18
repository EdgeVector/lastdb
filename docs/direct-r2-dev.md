# Run LastDB with direct R2 sync in DEV

Use the CLI and daemon together from the protected main Mac build. The
normal release still uses relay sync. Create a fresh personal DEV home
with `lastdb admin backup init --env dev --into <home> --recovery-phrase-out <home>/recovery-phrase.txt`.
Enroll it with `lastdb --data-dir <home> cloud connect --env dev`.
Keep the private recovery phrase with the owner. The DEV service
must admit the owner and database. Set `LASTDB_ENV=dev`, configure the
normal DEV endpoints and set `LASTDB_DIRECT_R2_CF_ACCOUNT` to the DEV
provider's public account identifier. No storage key belongs on the device.

Run `lastdbd --data-dir <absolute-home> --sync-mode r2` and use the normal
owner socket. The daemon persists the transport choice before opening the
database. It writes the owner's verification key, private lookup locator
and database identifier to an owner-only `direct-r2-enrollment.json`.
Use this file privately for DEV admission. Keep it out of logs and Git.
If admission is pending, resume with the same home and option.
A standard launch refuses the
marked home to protect the unsent queue. Existing relay homes cannot be
converted in place.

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
`lastdb --data-dir <new-home> read --restored -`. Supply a normal
key list or keyed read on stdin. Compare keys, records and revisions
with the original database. This command takes the home lock and
starts no sync loop. It refuses enrolled homes and file export.
Reconnect to DEV only when the recovered home should become a writer.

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
