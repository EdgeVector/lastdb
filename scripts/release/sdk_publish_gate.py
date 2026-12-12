#!/usr/bin/env python3
"""Refuse an SDK publish unless this commit is on main with a passed ci-required check.

Used by `.github/workflows/sdk-release.yml` before npm or crates.io publish. On a push to
main the aggregator check named `ci-required` does not exist until the other CI jobs finish,
so this waits for that check to appear and succeed.
"""

from __future__ import annotations

import json
import os
import subprocess
import time

DEADLINE_SECS = 1500
POLL_SECS = 15


def ci_required_runs(repo: str, sha: str) -> list[dict]:
    found: list[dict] = []
    page = 1
    while True:
        raw = subprocess.check_output(
            [
                "gh",
                "api",
                f"repos/{repo}/commits/{sha}/check-runs?per_page=100&page={page}",
            ],
            text=True,
        )
        batch = json.loads(raw).get("check_runs", [])
        found.extend(run for run in batch if run.get("name") == "ci-required")
        if len(batch) < 100:
            return found
        page += 1


def main() -> None:
    repo = os.environ["GITHUB_REPOSITORY"]
    sha = os.environ["GITHUB_SHA"]
    subprocess.check_call(["git", "fetch", "origin", "main"])
    if subprocess.call(["git", "merge-base", "--is-ancestor", sha, "origin/main"]) != 0:
        raise SystemExit(
            f"::error::{sha} is not on main; the SDK is published from main only"
        )

    deadline = time.monotonic() + DEADLINE_SECS
    while True:
        runs = ci_required_runs(repo, sha)
        if any(
            run.get("status") == "completed" and run.get("conclusion") == "success"
            for run in runs
        ):
            print(f"Verified passed ci-required check on {sha}")
            return
        failed = [
            run
            for run in runs
            if run.get("status") == "completed" and run.get("conclusion") != "success"
        ]
        if failed:
            observed = [(run.get("status"), run.get("conclusion")) for run in runs]
            raise SystemExit(
                f"::error::ci-required has not succeeded on {sha} "
                f"(observed={observed!r}); refusing SDK publish"
            )
        if time.monotonic() < deadline:
            if runs:
                print(f"Waiting for running ci-required check on {sha}...")
            else:
                print(f"Waiting for ci-required check to appear on {sha}...")
            time.sleep(POLL_SECS)
            continue
        observed = [(run.get("status"), run.get("conclusion")) for run in runs]
        raise SystemExit(
            f"::error::ci-required has not succeeded on {sha} "
            f"(observed={observed!r}); refusing SDK publish"
        )


if __name__ == "__main__":
    main()
