# Nightly and stable release: source choice and gates

Rule: a release builds the commit its workflow run started on (the main tip at dispatch, so it holds the
merge just made). It waits only for gates that are running, and it stops at once, naming the newest main
commit whose gates all passed, when a gate of that commit was cancelled, failed, timed out or skipped.

Why not another commit: the attestation and the publish step bind the workflow commit to the built commit
(`GITHUB_SHA` equals the plan source), so releasing a different commit needs a new run. The failure message
says to dispatch again, which starts a run on the new main tip.

## How a gate is classified

`scripts/release/nightly_gates.py` (`classify_gate`, used by both releases) reads, for the exact commit, the
newest check run of each gate name and the newest workflow run of the workflow that produces it.

| State | Meaning | Wait |
|---|---|---|
| passed | the newest check run succeeded | done |
| running | a check or workflow run is queued or in progress | keep waiting (5400 s cap) |
| never started | no workflow run exists yet | keep waiting 300 s, then fail naming the gate |
| dead | cancelled, failure, timed_out, skipped (check or workflow run) | fail at once: gate, run URL, conclusion, remedy |

A workflow run that ends before any job starts leaves no check run, so a missing check run is judged by its
workflow run. A rerun creates a newer check run of the same name, which replaces the older one.

## Why a main push no longer cancels ci-required

`ci-required.yml` used one concurrency group per ref. GitHub keeps one running and one pending run per group,
so a push that arrived while a run was pending replaced the pending run (cancelled, no jobs). That left the
merged commit with no `ci-required` result. Main pushes now use one group per run. Pull requests still
replace their own older run. `bench.yml`, `log-sync-proofs.yml` and `codeql.yml` already use per-run groups
on main.

Pull requests and publications use the real selected-source gate evaluation. Fixed-commit expectation
checks are retired. The required package, build, attestation and publication paths remain in
`nightly-complete`; publication still requires every exact-source gate.

## Release to the DEV updater only

For a new accepted main commit, dispatch `nightly-release.yml` with
`dev_only=true`. This uses the normal nightly release gates, Developer ID
signing, notarization and attestations. The public prerelease is permanent.
The signed manifest limits updater distribution to DEV. Verify the tag,
source, archive digest and both binary hashes against the signed DEV list.

Check the subsequent `node-list-publish.yml` run. The DEV list and updater
proof must succeed, and the production listing job must be skipped.
Retrying the same tag keeps its distribution scope. To publish a general
release later, use a new accepted source through the normal release process.
Only a signed DEV-only nightly enables R2. A production connection
cannot select it. The updater checks that a candidate can reopen an R2
home before stopping the running daemon. Keep R2 homes on a compatible
DEV release until the regular channel supports their transport.

## Publication credentials and the stable handoff

Release REST calls use only the current repository's `github.token`. Native tag
creation uses `NIGHTLY_TAG_TOKEN`; tap tags and formula branches use
`STABLE_GIT_TOKEN`. These write credentials reach Git smart HTTP through an
in-memory authentication header. They never replace `GH_TOKEN`, enter command
arguments, or perform REST calls. Existing refs and uploaded bytes are immutable.

The native stable workflow publishes its signed, attested candidate and pushes
`stable/X.Y.Z` in the tap. The tap's `stable-publisher.yml` validates the exact
formula commit, accepted native source, original parent tag, plan, signed bundle
and smoke proof before publishing the candidate assets. An authorized operator
creates and arms that branch's ordinary PR **outside Actions**; organization
policy forbids Actions from creating PRs. Both publishers print the compare URL
and wait at 30-second intervals, with a 140-minute deadline. The PR body must
include the exact `Source: <40-character source>` and `Validation: <native run URL>`
shown in the formula commit. No organization permission change is needed.

After the exact PR merges and its normal gates pass, the tap receiver runs or
reuses the exact accepted-main `post-promotion-qualification.yml` operation. Only
its successful public installation, upgrade, rollback and DEV operations permit
stable promotion. The native publisher independently verifies that successful
run, its exact formula bytes, the merged PR and the release asset hashes before
reporting success. A prerelease flag alone is never proof of qualification.

For recovery, manually dispatch the tap publisher on `main` with the original
`stable/X.Y.Z` branch name. If automatic branch deletion already occurred, the
trusted tap bootstrap resolves the one matching merged PR's immutable pull head.
It reuses the same source, run, candidate, original tag and successful gates.
A failed post-promotion attempt needs a fresh real qualification; a completed
native publication timeout is recoverable only when all its prerequisite jobs
passed. No new release identity or replacement asset is permitted.

Closing the exact formula PR without merging abandons that publication, and both
publishers stop. Its tag and assets still reserve the version. A corrected
publication advances beyond immutable tap version tags, even when its rejected
predecessor never changed the accepted formula. A retry of the original native
run keeps the version reserved by its exact source-and-run candidate tag.

The owned native candidate prerelease retains its original plan and smoke
attestations for this recovery path. The release maintainer retires it only when
the corresponding stable release is deliberately retired and no longer supports
recovery. Raw logs remain in CI; no generated receipts are committed to Git.
