#!/usr/bin/env python3
"""Refuse an SDK publish unless this commit is on main with a passed ci-required check.

Used by `.github/workflows/sdk-release.yml` before npm or crates.io publish. Waits for a
running `ci-required` check so a push to main can publish in the same run as the gate.
"""

from __future__ import annotations

import json
import os
import subprocess
import time


def main() -> None:
    repo = os.environ["GITHUB_REPOSITORY"]
    sha = os.environ["GITHUB_SHA"]
    subprocess.check_call(["git", "fetch", "origin", "main"])
    if subprocess.call(["git", "merge-base", "--is-ancestor", sha, "origin/main"]) != 0:
        raise SystemExit(
            f"::error::{sha} is not on main; the SDK is published from main only"
        )

    deadline = time.monotonic() + 900
    while True:
        raw = subprocess.check_output(
            [
                "gh",
                "api",
                f"repos/{repo}/commits/{sha}/check-runs?check_name=ci-required&per_page=100",
            ],
            text=True,
        )
        runs = [
            run
            for run in json.loads(raw).get("check_runs", [])
            if run.get("name") == "ci-required"
        ]
        if any(
            run.get("status") == "completed" and run.get("conclusion") == "success"
            for run in runs
        ):
            print(f"Verified passed ci-required check on {sha}")
            return
        pending = any(run.get("status") in ("queued", "in_progress") for run in runs)
        if pending and time.monotonic() < deadline:
            print(f"Waiting for running ci-required check on {sha}...")
            time.sleep(15)
            continue
        observed = [(run.get("status"), run.get("conclusion")) for run in runs]
        raise SystemExit(
            f"::error::ci-required has not succeeded on {sha} "
            f"(observed={observed!r}); refusing SDK publish"
        )


if __name__ == "__main__":
    main()
