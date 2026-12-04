#!/usr/bin/env python3
"""Classify the exact-source release gates, wait for the running ones, and fail at once on a dead one."""

from __future__ import annotations

import os
from pathlib import Path
import time

from nightly_plan import CHECKS, RELEASE_GATE_WAIT_SECONDS, REPOSITORY, _git, _latest_checks, _sha, gh_json

# The workflow file that produces each gate. A workflow run that ends before any job starts (for example a
# queued run replaced by a newer push) leaves no check run, so a missing check run is judged by its workflow run.
GATE_WORKFLOWS = {"ci-required": "ci-required.yml", "benchmark-complete": "bench.yml",
                  "log-sync-proofs-complete": "log-sync-proofs.yml",
                  **{name: "codeql.yml" for name in CHECKS if name.startswith("CodeQL security")}}
# A gate whose workflow run does not exist yet is given this long (from the start of the wait) to appear.
NEVER_STARTED_GRACE_SECONDS = 300
MAX_WORKFLOW_RUN_PAGES = 10
GATE_STATES = ("passed", "running", "never_started", "dead")
# Dry-run commits (2026-12-02). CANCELLED_SOURCE: its ci-required run was replaced by the next push
# before any job started. GREEN_SOURCE: every gate passed.
CANCELLED_SOURCE = "57bfd42eea04e1e58164bcccf97bf25f53c75331"
GREEN_SOURCE = "f39f78029c410c0a35ae6c1f5556b43b067d87af"


def _workflow_runs_detail(source):
    """The newest non-schedule run of each gate workflow at one exact source, plus scheduled run IDs."""
    latest, scheduled, single_run = {}, set(), set()
    for wf_file in sorted(set(GATE_WORKFLOWS.values())):
        seen, total = 0, 0
        for page in range(1, MAX_WORKFLOW_RUN_PAGES + 1):
            result = gh_json(
                f"repos/{REPOSITORY}/actions/workflows/{wf_file}/runs"
                f"?head_sha={source}&per_page=100&page={page}"
            )
            rows, total = result["workflow_runs"], result["total_count"]
            if (not isinstance(rows, list) or len(rows) > 100
                    or type(total) is not int or not 0 <= total <= MAX_WORKFLOW_RUN_PAGES * 100):
                raise ValueError("The exact-source workflow run list exceeds its bound")
            for run in rows:
                if run.get("head_sha") != source:
                    raise ValueError("A workflow run belongs to another source")
                if str(run.get("path", "")) != f".github/workflows/{wf_file}":
                    continue
                identity = run["id"]
                if type(identity) is not int or identity <= 0:
                    raise ValueError("An exact-source workflow run identity is invalid")
                # Advisory scheduled runs (e.g. daily bench.yml or weekly codeql.yml) must not
                # collide with or abort exact-source commit gates.
                if run.get("event") == "schedule":
                    scheduled.add(identity)
                    continue
                if wf_file not in latest or identity > latest[wf_file]["id"]:
                    latest[wf_file] = run
            seen += len(rows)
            if seen >= total:
                break
            if not rows:
                raise ValueError("The exact-source workflow run list ended before its reported count")
        else:
            raise ValueError("The exact-source workflow run list did not finish within its bound")
        if total == 1 and wf_file in latest and latest[wf_file].get("run_attempt", 1) == 1:
            single_run.add(wf_file)
    return latest, frozenset(scheduled), frozenset(single_run)


def _workflow_runs(source):
    """The newest non-schedule workflow run of each gate workflow at one exact source."""
    return _workflow_runs_detail(source)[0]


def classify_gate(check, run):
    """One gate's state from its newest check run and its workflow's newest run at one source.

    passed: the check succeeded. running: a check or workflow run is queued or in progress.
    dead: the check or the workflow run ended without success (cancelled, failure, timed_out, skipped,
    and so on). It will not finish by itself. never_started: no workflow run exists yet (or its run
    succeeded and reported no check). A newer check run of the same name replaces an older one, so a
    rerun that succeeds replaces the cancelled attempt, and a rerun that is still running is awaited.
    """
    # An already-passed check for this exact commit stays passed even if another run starts later.
    if check is not None and check.get("status") == "completed" and check.get("conclusion") == "success":
        return {"state": "passed", "conclusion": "success", "url": check.get("html_url")}
    # A rerun keeps its workflow run identity but creates fresh jobs and checks.  Until
    # that rerun completes, an earlier failed check must not make the release give up.
    if run is not None and run.get("status") != "completed":
        return {"state": "running", "conclusion": run.get("status"), "url": run.get("html_url")}
    if check is not None:
        if check.get("status") != "completed":
            return {"state": "running", "conclusion": check.get("status"), "url": check.get("html_url")}
        return {"state": "dead", "conclusion": check.get("conclusion"), "url": check.get("html_url"), "kind": "check"}
    if run is None:
        return {"state": "never_started", "conclusion": None, "url": None}
    if run.get("conclusion") == "success":
        return {"state": "never_started", "conclusion": "success (no check reported)", "url": run.get("html_url")}
    return {"state": "dead", "conclusion": run.get("conclusion"), "url": run.get("html_url"), "kind": "workflow run"}


def _collect_gates(source):
    """Classify every gate at one exact source and return both gate states and selected checks."""
    # Check runs alone cannot identify an active rerun: GitHub leaves the previous
    # completed check visible until the rerun creates its replacement.
    runs, scheduled, single_run_workflows = _workflow_runs_detail(source)
    single_run_checks = frozenset(
        name for name, wf_file in GATE_WORKFLOWS.items() if wf_file in single_run_workflows
    )
    expected_run_ids = {
        name: runs[wf_file]["id"] for name, wf_file in GATE_WORKFLOWS.items() if wf_file in runs
    }
    latest = _latest_checks(
        source,
        ignored_run_ids=scheduled,
        single_run_checks=single_run_checks,
        expected_run_ids=expected_run_ids,
    )
    states = {name: classify_gate(latest.get(name), runs.get(GATE_WORKFLOWS[name])) for name in CHECKS}
    return states, latest


def classify_gates(source):
    """Classify every gate at one exact source from its check runs and workflow runs."""
    return _collect_gates(source)[0]


def table(states):
    return "\n".join(f"  {name}: {value['state']}"
                     + (f" ({value['conclusion']})" if value["conclusion"] and value["state"] != "passed" else "")
                     + (f" {value['url']}" if value["url"] and value["state"] != "passed" else "")
                     for name, value in states.items())


def dead_gates(source, states):
    """The failure for gates that cannot finish, or None. Names the gate, the run, its conclusion, and the remedy."""
    dead = {name: value for name, value in states.items() if value["state"] == "dead"}
    if not dead:
        return None
    lines = [f"{name}: its {value['kind']} {value['url']} ended {value['conclusion']}" for name, value in dead.items()]
    return RuntimeError(
        f"The exact-source gates cannot pass for {source}, so the release stops now instead of waiting. "
        + "; ".join(lines) + ". Dispatch the nightly again (it takes the main tip at that time), "
        "or rerun the named check and dispatch again.")


def wait_gates(plan, wait_seconds=RELEASE_GATE_WAIT_SECONDS):
    """Require current Actions successes for every named context at one source.

    Waits only for gates that are running or queued. A gate that was cancelled, failed, timed out or was
    skipped fails the wait at once. A gate whose workflow run never appears fails after a short grace.
    """
    if (not isinstance(plan, dict) or plan.get("repository") != REPOSITORY
            or plan.get("event_name") not in {"pull_request", "workflow_dispatch", "schedule", "push"}):
        raise ValueError("The nightly gate plan identity is invalid")
    source = _sha(plan.get("source"), "source")
    if type(wait_seconds) is not int or not 0 <= wait_seconds <= 7200:
        raise ValueError("The nightly gate wait must be between 0 and 7200 seconds")
    if plan["event_name"] == "pull_request":
        return {"skipped": True, "reason": "PR builds do not publish releases", "source": source}
    begin = time.monotonic()
    deadline = begin + wait_seconds
    grace = min(NEVER_STARTED_GRACE_SECONDS, wait_seconds)
    while True:
        states, latest = _collect_gates(source)
        failure = dead_gates(source, states)
        if failure is not None:
            summary(f"### Exact-source gates for `{source}`\n\n```\n{table(states)}\n```\n")
            raise failure
        if all(value["state"] == "passed" for value in states.values()):
            return {"skipped": False, "source": source,
                    "checks": {name: {"id": latest[name]["id"], "url": latest[name]["html_url"]} for name in CHECKS}}
        missing = [name for name, value in states.items() if value["state"] == "never_started"]
        if missing and time.monotonic() - begin >= grace:
            summary(f"### Exact-source gates for `{source}`\n\n```\n{table(states)}\n```\n")
            raise RuntimeError("The exact-source gates never started: " + ", ".join(missing)
                               + f" (no workflow run or check exists after {int(grace)}s). Dispatch the nightly again, "
                               "or start the named workflow for this commit.")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            waiting = [name for name, value in states.items() if value["state"] != "passed"]
            summary(f"### Exact-source gates for `{source}`\n\n```\n{table(states)}\n```\n")
            raise RuntimeError("The exact-source gates remain unavailable: " + ", ".join(waiting))
        print("Exact-source gates still running or queued: "
              + ", ".join(name for name, value in states.items() if value["state"] != "passed"), flush=True)
        time.sleep(min(30, remaining))


def summary(text):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with Path(path).open("a") as target:
            target.write(text + "\n")


def choose_source(source):
    """State and check the release source. The rule, in one sentence:

    A release builds the commit its workflow run started on (the main tip at dispatch, which holds the
    merge the owner just made); it waits only for gates that are running, and it stops at once, naming the
    newest main commit whose gates all passed, when a gate of that commit was cancelled, failed or skipped.

    The commit cannot be another one: the attestation and the publish step bind the workflow commit to the
    built commit, so a different source needs a new run, which is what the failure tells the owner to start.
    """
    states = classify_gates(source)
    lines = ["### Nightly source choice", "", f"Chosen: `{source}` (the commit this workflow run started on).", "",
             "Gates:", "```", table(states), "```"]
    failure = dead_gates(source, states)
    newer, green = [], None
    try:
        tip = _git("rev-parse", "refs/remotes/origin/main")
        newer = _git("rev-list", "--first-parent", f"{source}..{tip}").split()
        # Look for the newest all-green commit only to advise on a failure.
        for candidate in (_git("rev-list", "--first-parent", "-n", "12", tip).split() if failure else []):
            others = classify_gates(candidate) if candidate != source else states
            if all(value["state"] == "passed" for value in others.values()):
                green = candidate
                break
    except (RuntimeError, ValueError, KeyError) as error:
        lines.append(f"Newer-commit lookup unavailable: {error}")
    if newer:
        lines.append(f"Newer commits on main: {len(newer)} (tip `{newer[0]}`). They are not released by this run.")
    if green:
        lines.append(f"Newest main commit with every gate passed: `{green}`.")
    if failure is not None:
        lines.append("Skipped: the chosen commit has a gate that cannot pass (see above).")
    summary("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)
    if failure is not None:
        raise RuntimeError(f"{failure} Newest main commit with every gate passed: {green or 'none within 12 commits'}.")
    return states


def dry_run(pr_head):
    """Exercise the gate logic on three commits and assert the answers (runs on pull requests only)."""
    started = time.monotonic()
    own = classify_gates(_sha(pr_head, "pull-request head"))
    print("(i) this pull request's head " + pr_head + ":\n" + table(own), flush=True)
    if any(value["state"] not in GATE_STATES for value in own.values()):
        raise AssertionError("The pull-request head has an unknown gate state")
    cancelled = classify_gates(CANCELLED_SOURCE)
    print("(ii) " + CANCELLED_SOURCE + " (its ci-required run was cancelled):\n" + table(cancelled), flush=True)
    ci = cancelled["ci-required"]
    if ci["state"] != "dead" or ci["conclusion"] != "cancelled":
        raise AssertionError("A cancelled ci-required run must classify as dead (cancelled)")
    try:
        wait_gates({"repository": REPOSITORY, "event_name": "workflow_dispatch", "source": CANCELLED_SOURCE}, 5400)
    except RuntimeError as error:
        message = str(error)
        if "ci-required" not in message or "cancelled" not in message or "/actions/runs/" not in message \
                or "Dispatch the nightly again" not in message or time.monotonic() - started > 120:
            raise AssertionError("The cancelled gate must fail at once naming the gate, run, and remedy") from error
        print("(ii) failed at once, as expected: " + message, flush=True)
    else:
        raise AssertionError("A cancelled gate must fail the wait")
    green = classify_gates(GREEN_SOURCE)
    print("(iii) " + GREEN_SOURCE + " (every gate passed):\n" + table(green), flush=True)
    if any(value["state"] != "passed" for value in green.values()):
        raise AssertionError("The known green commit must classify every gate as passed")
    result = wait_gates({"repository": REPOSITORY, "event_name": "workflow_dispatch", "source": GREEN_SOURCE}, 0)
    if result["skipped"] or set(result["checks"]) != set(CHECKS):
        raise AssertionError("The known green commit must pass the wait")
    summary("### Gate dry run\n\nAll three cases gave the expected answer: this pull request's head was classified, "
            f"`{CANCELLED_SOURCE}` failed at once (ci-required cancelled), and `{GREEN_SOURCE}` passed.\n")
    return {"dry_run": "passed", "cases": 3}
