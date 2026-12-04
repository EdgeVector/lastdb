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
