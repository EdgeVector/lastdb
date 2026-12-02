#!/usr/bin/env python3
"""Dispatch People DEV sharing against a LastDB SHA and wait for the result.

People owns the recipes and the DEV publisher secrets
(EdgeVector/people `.github/workflows/dev-sharing.yml`). This gate starts
that workflow on people main with `lastdb_source_sha` and fails when any
sharing leg fails. It uses `secrets.GH_PAT` for the cross-repo workflow
dispatch.

Use the ID returned by dispatch. Require the exact People run name
`DEV sharing (<40-hex SHA>)` on `head_branch=main` (case-insensitive on the
title/`name` fields). There is no “newest dispatch” fallback and no adoption
of a concurrent run for a different LastDB SHA or ref.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

PEOPLE = "EdgeVector/people"
WORKFLOW = "dev-sharing.yml"
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
# Find must fail well before the 120-minute job timeout (ci-required.yml).
DEFAULT_FIND_SECONDS = 20 * 60
# Total budget for find + People legs; leave margin under timeout-minutes: 120.
DEFAULT_WAIT_SECONDS = 100 * 60
SHARING_LEGS = (
    "people-share in DEV",
    "people-share-roles in DEV",
    "people-circles in DEV",
    "people-scale in DEV",
    "people-prepare in DEV",
    "people-link in DEV",
    "people-direct in DEV",
    "people-org in DEV",
    "people-org-lifecycle in DEV",
    "people-org-restore in DEV",
)
# Seconds between looks. The People run takes about 8 minutes; a 30 second look
# added up to 30 seconds after the last leg finished.
FIND_POLL_SECONDS = 5
RUN_POLL_SECONDS = 10


def gh_api(path: str, method: str = "GET", body: dict | None = None) -> subprocess.CompletedProcess:
    cmd = ["gh", "api", "--method", method, path]
    if body is None:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    return subprocess.run(
        cmd + ["--input", "-"],
        input=json.dumps(body),
        capture_output=True,
        text=True,
        timeout=120,
    )


def require_token() -> None:
    if os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN"):
        return
    print(
        "people-dev-sharing-gate: GH_TOKEN is empty.\n"
        "Set secrets.GH_PAT on EdgeVector/lastdb with Actions write on "
        f"{PEOPLE}.",
        file=sys.stderr,
    )
    sys.exit(2)


def dispatch(sha: str, mode: str) -> int:
    # Only mode + lastdb_source_sha: leave lastdb_release and relay_url unset.
    result = gh_api(
        f"repos/{PEOPLE}/actions/workflows/{WORKFLOW}/dispatches",
        method="POST",
        body={
            "ref": "main",
            "return_run_details": True,
            "inputs": {
                "lastdb_source_sha": sha,
                "mode": mode,
            },
        },
    )
    if result.returncode == 0:
        run_id = json.loads(result.stdout).get("workflow_run_id")
        if type(run_id) is not int or run_id <= 0:
            sys.exit("people-dev-sharing-gate: dispatch returned no valid run ID")
        print(f"people-dev-sharing-gate: dispatched {WORKFLOW} run {run_id} for {sha}", flush=True)
        return run_id
    detail = (result.stderr or result.stdout or "").strip()[:500]
    print(
        "people-dev-sharing-gate: FAIL dispatching People DEV sharing "
        f"(exit {result.returncode}): {detail}\n"
        "Need secrets.GH_PAT on EdgeVector/lastdb with permission to "
        f"workflow_dispatch {PEOPLE} `{WORKFLOW}` (Actions: write on that "
        "repository). Fine-grained: Actions write + Contents read on people. "
        "Classic: the `workflow` scope plus repo access.",
        file=sys.stderr,
    )
    sys.exit(1)


def list_runs() -> list[dict]:
    result = gh_api(
        f"repos/{PEOPLE}/actions/workflows/{WORKFLOW}/runs"
        "?event=workflow_dispatch&per_page=100"
    )
    if result.returncode != 0:
        print(
            f"people-dev-sharing-gate: run list failed: {(result.stderr or '')[:200]}",
            flush=True,
        )
        return []
    return json.loads(result.stdout).get("workflow_runs", [])


def parse_created(run: dict) -> datetime | None:
    created = run.get("created_at") or ""
    try:
        return datetime.fromisoformat(created.replace("Z", "+00:00"))
    except ValueError:
        return None


def expected_run_name(sha: str) -> str:
    return f"DEV sharing ({sha.lower()})"


def run_title(run: dict) -> str:
    """People run-name lives in `name`; `display_title` usually mirrors it."""
    for key in ("name", "display_title"):
        value = (run.get(key) or "").strip()
        if value:
            return value
    return ""


def run_identity_matches(run: dict, sha: str) -> bool:
    """True only for people main workflow_dispatch of this exact LastDB SHA."""
    if run.get("head_branch") != "main" or run.get("event") != "workflow_dispatch":
        return False
    # Compare case-insensitively: GitHub may normalize display casing.
    title = run_title(run).lower()
    return title == expected_run_name(sha).lower()


def find_run(run_id: int, sha: str, not_before: datetime) -> dict | None:
    """A delayed workflow index must neither hide this run nor supply a different one."""
    result = gh_api(f"repos/{PEOPLE}/actions/runs/{run_id}")
    if result.returncode:
        return None
    run = json.loads(result.stdout)
    created = parse_created(run)
    if created is None or created < not_before - timedelta(seconds=5):
        return None
    if run.get("id") != run_id or not run_identity_matches(run, sha):
        return None
    return run


def job_rows(run_id: int) -> list[dict]:
    result = gh_api(f"repos/{PEOPLE}/actions/runs/{run_id}/jobs?per_page=50")
    if result.returncode != 0:
        return []
    return json.loads(result.stdout).get("jobs", [])


def print_legs(run_id: int, html_url: str) -> None:
    jobs = {job.get("name"): job for job in job_rows(run_id)}
    print(f"people-dev-sharing-gate: run {html_url}", flush=True)
    for name in SHARING_LEGS:
        job = jobs.get(name)
        if job is None:
            print(f"  - {name}: absent", flush=True)
            continue
        print(
            f"  - {name}: {job.get('conclusion') or job.get('status')}",
            flush=True,
        )


def print_recent_dispatch_titles(sha: str) -> None:
    """Diagnostics when find misses: show recent main dispatch titles."""
    want = expected_run_name(sha).lower()
    print(
        "people-dev-sharing-gate: recent workflow_dispatch on people "
        f"(looking for {want!r} on main):",
        flush=True,
    )
    shown = 0
    for run in list_runs()[:15]:
        title = run_title(run)
        branch = run.get("head_branch") or ""
        print(
            f"  - id={run.get('id')} branch={branch!r} "
            f"title={title!r} created={run.get('created_at')}",
            flush=True,
        )
        shown += 1
    if shown == 0:
        print("  - (none listed)", flush=True)


def wait_for_run(
    run_id: int,
    sha: str,
    not_before: datetime,
    find_seconds: int,
    wait_seconds: int,
) -> dict:
    find_deadline = time.monotonic() + find_seconds
    total_deadline = time.monotonic() + wait_seconds
    run = None
    while time.monotonic() < find_deadline:
        run = find_run(run_id, sha, not_before)
        if run is not None:
            break
        print(
            "people-dev-sharing-gate: waiting for a workflow_dispatch whose "
            f"run-name is exactly {expected_run_name(sha)!r} on main",
            flush=True,
        )
        time.sleep(FIND_POLL_SECONDS)
    if run is None:
        print_recent_dispatch_titles(sha)
        print(
            f"people-dev-sharing-gate: FAIL no People DEV sharing run named "
            f"{expected_run_name(sha)!r} on main appeared within {find_seconds}s. "
            "People main must embed lastdb_source_sha in run-name (people #37). "
            "There is no newest-dispatch fallback.",
            file=sys.stderr,
        )
        sys.exit(1)
    html_url = run.get("html_url", "")
    title = run_title(run)
    print(
        f"people-dev-sharing-gate: watching run {run_id} ({title}) {html_url}",
        flush=True,
    )
    while time.monotonic() < total_deadline:
        result = gh_api(f"repos/{PEOPLE}/actions/runs/{run_id}")
        if result.returncode != 0:
            print(
                f"people-dev-sharing-gate: run query failed, retrying: "
                f"{(result.stderr or '')[:200]}",
                flush=True,
            )
            time.sleep(30)
            continue
        run = json.loads(result.stdout)
        # Re-check identity so a watched id can never authorize another SHA/ref.
        if run.get("id") != run_id or not run_identity_matches(run, sha):
            print(
                f"people-dev-sharing-gate: FAIL watched run {run_id} identity "
                f"title={run_title(run)!r} head_branch={run.get('head_branch')!r} "
                f"does not match {expected_run_name(sha)!r} on main",
                file=sys.stderr,
            )
            sys.exit(1)
        status = run.get("status")
        if status == "completed":
            return run
        print(f"people-dev-sharing-gate: run status {status}", flush=True)
        time.sleep(RUN_POLL_SECONDS)
    print_legs(run_id, html_url)
    print(
        f"people-dev-sharing-gate: FAIL run {run_id} did not finish within "
        f"{wait_seconds}s: {html_url}",
        file=sys.stderr,
    )
    sys.exit(1)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sha", required=True, help="40-hex LastDB commit to prove")
    parser.add_argument("--mode", default="all", help="People sharing mode (default all)")
    parser.add_argument(
        "--find-seconds",
        type=int,
        default=DEFAULT_FIND_SECONDS,
        help="Fail if the exact-SHA run-name does not appear (default 1200)",
    )
    parser.add_argument(
        "--wait-seconds",
        type=int,
        default=DEFAULT_WAIT_SECONDS,
        help="Total find+complete budget (default 6000, under the 120m job)",
    )
    args = parser.parse_args()
    sha = args.sha.strip().lower()
    if not SHA_RE.match(sha):
        print(
            f"people-dev-sharing-gate: FAIL sha must be 40 hex, got {args.sha!r}",
            file=sys.stderr,
        )
        return 2
    if args.find_seconds < 60 or args.wait_seconds < args.find_seconds:
        print(
            "people-dev-sharing-gate: FAIL need find-seconds >= 60 and "
            "wait-seconds >= find-seconds",
            file=sys.stderr,
        )
        return 2
    require_token()
    not_before = datetime.now(timezone.utc)
    run_id = dispatch(sha, args.mode)
    run = wait_for_run(run_id, sha, not_before, args.find_seconds, args.wait_seconds)
    if not run_identity_matches(run, sha):
        print(
            f"people-dev-sharing-gate: FAIL completed run {run.get('id')} identity "
            f"title={run_title(run)!r} head_branch={run.get('head_branch')!r} "
            f"does not match {expected_run_name(sha)!r} on main",
            file=sys.stderr,
        )
        return 1
    print_legs(run["id"], run.get("html_url", ""))
    conclusion = run.get("conclusion")
    if conclusion == "success":
        print(
            f"people-dev-sharing-gate: OK {run.get('html_url')} "
            f"identity={expected_run_name(sha)}",
        )
        return 0
    print(
        f"people-dev-sharing-gate: FAIL People DEV sharing concluded "
        f"{conclusion}: {run.get('html_url')}",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
