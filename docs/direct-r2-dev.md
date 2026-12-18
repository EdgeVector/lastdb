# Direct R2 on an ephemeral node

A development build of `lastdbd` with the `direct-r2-dev` feature accepts
`--direct-r2-dev <new-home>`. It runs one bounded upload and recovery.
Regular startup and existing homes keep their normal sync behavior.

Use the Apple silicon artifact from `direct-r2-mac.yml` for offline staging.
For live DEV, the protected infrastructure workflow builds a separate
artifact from an accepted main revision after approval for one run.
Check the reviewed
source revision, run, attempt, archive digest, binary digest and signature.
Keep the binary and homes in a private temporary directory. Do not install
this build over an existing service. Public builds lack the compile-time
approval context and cannot proceed to creation signing.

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
