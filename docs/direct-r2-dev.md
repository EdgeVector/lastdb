# Cloud logs and snapshots in DEV

Connect a new node using `lastdb --data-dir <home> cloud connect --env dev`.
Start it normally. For a disposable organization, use
`lastdb dev --session <name> up --env dev --preset org` with the People app.
Both use the same relay. No storage credentials, owner registration step
or sync flag are needed on the node.

Each database has snapshots. Each writer's device has its own stream.
LastDB signs and encrypts data, then asks the relay for a presigned upload
using `/relay/v5/log/put`. Lambda chooses R2 for snapshot files, manifests
and log segments. Ordinary file attachments still use `blob/put` and B2.
The node uploads directly to the returned URL and confirms with the
same database, digest and length, signing the commit with a fresh nonce.
The relay verifies storage and charges the publisher once. Interrupted
uploads stay pending on the node until the relay confirms them.

The existing signed creation and grants determine who can publish.
Writers publish their own data. Contributors can submit a proposal that
only the publisher can settle. A reader cannot upload either. The relay
checks the signed frames before accepting a member's segment and advances
its stream position only after the bytes have been confirmed. A confirmed
object alone does not publish a change.

Readers use the relay's existing snapshot and stream index. They fetch
the referenced bytes using the returned URLs and verify the digest,
signatures and chain. For recovery, use the normal
`lastdb cloud restore --env dev --into <fresh-home> --recovery-phrase-stdin`
with the phrase supplied privately on stdin. Existing stored objects stay
at their recorded locations. New writes do not move or delete backups.

## Earlier DEV homes

Homes already marked by the earlier owner-only DEV build keep their own
history. Use the compatible DEV build and `--sync-mode r2` when restoring
that history into a fresh home, with `LASTDB_DIRECT_R2_READ_ORIGIN` (or
`direct_r2_read_origin` in `LASTDB_DEV_ENVIRONMENTS_JSON` /
`~/.config/lastdb/dev-environments.json`) configured for the DEV read origin.
A normal start of a marked home preserves its original transport. Do not
remove the marker or use the old flag to create a new database. There is no
implicit conversion of a backup.

## Offline staging and earlier one-shot verification

The separate `direct-r2-mac.yml` workflow builds developer artifacts for
Apple silicon and Linux. Its temporary artifacts are separate from the
signed release and the DEV update list.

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
passing the run number, deadline, scope digest, API identifier and URL, R2
account, bucket name, read origin, package digest and nonce on private stdin.
The daemon checks the protected build, run and approved digest before signing
and again before publishing. The same operator submits the signed
creation privately and confirms activation for that run and digest. The node
never receives a storage key or operator credentials. Keep working files
private and send no home, binding or signed request to CI.

The node checks the first file is absent, publishes encrypted data using
short-lived upload links and verifies immediate readback. It closes the
writer, restores snapshot 1 into a separate empty home, replays one file,
checks the next file is missing and compares the restored record by key.
An interrupted publication needs reconciliation. Never rerun it blindly.
