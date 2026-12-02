#!/usr/bin/env python3
"""Freeze a nightly source and require its exact GitHub Actions checks."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import tempfile
import time


REPOSITORY = "EdgeVector/lastdb"
ACTIONS_APP_ID = 15368
CHECKS = ("ci-required", "benchmark-complete", "log-sync-proofs-complete",
          "CodeQL security (actions)", "CodeQL security (python)", "CodeQL security (rust)",
          "CodeQL security (ruby)", "CodeQL security (javascript-typescript)")
# The workflow file that produces each gate. A workflow run that ends before any job starts (for example a
# queued run replaced by a newer push) leaves no check run, so a missing check run is judged by its workflow run.
GATE_WORKFLOWS = {"ci-required": "ci-required.yml", "benchmark-complete": "bench.yml",
                  "log-sync-proofs-complete": "log-sync-proofs.yml",
                  **{name: "codeql.yml" for name in CHECKS if name.startswith("CodeQL security")}}
# A gate whose workflow run does not exist yet is given this long (from the start of the wait) to appear.
NEVER_STARTED_GRACE_SECONDS = 300
GATE_STATES = ("passed", "running", "never_started", "dead")
# Dry-run commits (2026-12-02). CANCELLED_SOURCE: its ci-required run was replaced by the next push
# before any job started. GREEN_SOURCE: every gate passed.
CANCELLED_SOURCE = "57bfd42eea04e1e58164bcccf97bf25f53c75331"
GREEN_SOURCE = "f39f78029c410c0a35ae6c1f5556b43b067d87af"
SHA = re.compile(r"[0-9a-f]{40}\Z")
CORE_VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
MAX_API_BYTES, MAX_ERROR_BYTES, MAX_PLAN_BYTES = 4 * 1024 ** 2, 64 * 1024, 16 * 1024
MAX_CHECK_PAGES, CHECKS_PER_PAGE = 10, 100


class MetadataError(RuntimeError):
    """A failed metadata command with numeric status and GitHub's own error message, if any.

    The message is the `message` field of the API's JSON error body (for example "Resource not
    accessible by integration"), bounded and limited to printable text. Child stderr is never shown.
    """

    def __init__(self, exit_code, http_status=None, message=None):
        if type(exit_code) is not int:
            raise ValueError("The metadata exit code is invalid")
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise ValueError("The metadata HTTP status is invalid")
        self.http_status = http_status
        self.message = message
        suffix = f" (HTTP {http_status})" if http_status is not None else ""
        detail = f": {message}" if message else ""
        super().__init__(f"A nightly metadata command failed with exit code {exit_code}{suffix}{detail}")


def _api_message(raw):
    """GitHub's bounded error message from a JSON body or the `gh` diagnostic."""
    try:
        value = json.loads(bytes(raw[:MAX_ERROR_BYTES]).decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        text = bytes(raw[:MAX_ERROR_BYTES]).decode("utf-8", errors="replace")
        match = re.search(r"(?:^|\n)gh: (.+?)(?: \(HTTP [1-5][0-9]{2}\))?(?:\n|$)", text)
        message = match.group(1) if match else None
    else:
        message = value.get("message") if isinstance(value, dict) else None
    if not isinstance(message, str):
        return None
    return "".join(char for char in message if char.isprintable())[:300] or None


def _capture(command, body=b"", timeout=45):
    """Read bounded child output without exposing its stderr or environment."""
    streams, buffers = selectors.DefaultSelector(), {"out": bytearray(), "err": bytearray()}
    process = None
    try:
        with tempfile.TemporaryFile() as source:
            source.write(body)
            source.seek(0)
            process = subprocess.Popen(command, stdin=source, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE)
            streams.register(process.stdout, selectors.EVENT_READ, "out")
            streams.register(process.stderr, selectors.EVENT_READ, "err")
            deadline = time.monotonic() + timeout
            while streams.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("A nightly metadata command exceeded its timeout")
                for key, _ in streams.select(min(1, remaining)):
                    chunk = os.read(key.fileobj.fileno(), 65536)
                    if not chunk:
                        streams.unregister(key.fileobj)
                        continue
                    target = buffers[key.data]
                    target.extend(chunk)
                    limit = MAX_API_BYTES if key.data == "out" else MAX_ERROR_BYTES
                    if len(target) > limit:
                        raise RuntimeError("A nightly metadata command exceeded its output bound")
            code = process.wait(timeout=max(.1, deadline - time.monotonic()))
            if code:
                statuses = re.findall(rb"\bHTTP ([1-5][0-9]{2})\b", buffers["err"])
                reason = _api_message(buffers["out"]) or _api_message(buffers["err"])
                raise MetadataError(code, int(statuses[-1]) if statuses else None, reason)
            return bytes(buffers["out"]).decode("utf-8")
    finally:
        streams.close()
        if process is not None:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            for stream in (process.stdout, process.stderr):
                if stream is not None:
                    stream.close()


def gh_json(endpoint, method="GET", payload=None):
    """Run one bounded GitHub API request; callers choose any mutation explicitly."""
    prefix = f"repos/{REPOSITORY}"
    if (not isinstance(endpoint, str) or len(endpoint) > 1000
            or not (endpoint == prefix or endpoint.startswith(prefix + "/"))
            or any(char in endpoint for char in ("\n", "\r", "\x00"))):
        raise ValueError("The nightly API endpoint is outside this repository")
    if method not in {"GET", "POST", "PATCH", "PUT", "DELETE"}:
        raise ValueError("The nightly API method is invalid")
    body = b"" if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    if len(body) > MAX_ERROR_BYTES:
        raise ValueError("The nightly API payload exceeds its bound")
    command = ["gh", "api", "--hostname", "github.com", "--method", method,
               "--header", "Accept: application/vnd.github+json",
               "--header", "X-GitHub-Api-Version: 2022-11-28", endpoint]
    if payload is not None:
        command += ["--input", "-"]
    output = _capture(command, body)
    return json.loads(output) if output.strip() else None


def _git(*arguments):
    return _capture(["git", *arguments], timeout=20).strip()


def _sha(value, name):
    if not isinstance(value, str) or not SHA.fullmatch(value):
        raise ValueError(f"The nightly {name} must be a complete source SHA")
    return value


def _read_json(path, maximum=MAX_PLAN_BYTES):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > maximum:
        raise ValueError("The nightly JSON file identity or size is invalid")
    with path.open("rb") as source:
        raw = source.read(maximum + 1)
    if len(raw) > maximum:
        raise ValueError("The nightly JSON file exceeds its bound")
    return json.loads(raw)


def load_plan(path):
    plan = _read_json(path)
    if (not isinstance(plan, dict) or plan.get("repository") != REPOSITORY
            or plan.get("event_name") not in {"pull_request", "workflow_dispatch", "schedule", "push"}
            or type(plan.get("publish")) is not bool):
        raise ValueError("The nightly plan identity is invalid")
    _sha(plan.get("source"), "source")
    _sha(plan.get("base"), "base")
    version = re.fullmatch(rf"{CORE_VERSION}-nightly\.([0-9]{{8}})\.g([0-9a-f]{{9}})",
                           plan.get("version", "")) if isinstance(plan.get("version"), str) else None
    tag = re.fullmatch(r"nightly-([0-9]{8})-([0-9a-f]{9})", plan.get("tag", "")) \
        if isinstance(plan.get("tag"), str) else None
    if not version or not tag or type(plan.get("epoch")) is not int or plan["epoch"] < 0:
        raise ValueError("The nightly plan version or source epoch is invalid")
    if version[1] != tag[1] or version[2] != plan["source"][:9] or tag[2] != plan["source"][:9]:
        raise ValueError("The nightly plan version does not identify its source")
    datetime.strptime(version[1], "%Y%m%d")
    if (not isinstance(plan.get("run_url"), str)
            or not re.fullmatch(r"https://github\.com/EdgeVector/lastdb/actions/runs/[0-9]+", plan["run_url"])):
        raise ValueError("The nightly plan run URL is invalid")
    if plan["event_name"] == "pull_request" and plan["publish"]:
        raise ValueError("A pull request cannot publish a nightly release")
    return plan


def make_plan(output):
    if os.environ.get("GITHUB_REPOSITORY") != REPOSITORY:
        raise ValueError("Nightly builds require the canonical repository")
    repository = gh_json(f"repos/{REPOSITORY}")
    if (not isinstance(repository, dict) or repository.get("full_name") != REPOSITORY
            or repository.get("private") is not False or repository.get("visibility") != "public"):
        raise ValueError("Nightly builds require a public repository")
    source = _sha(os.environ.get("SOURCE_SHA"), "source")
    if _git("rev-parse", "HEAD") != source or _git("status", "--porcelain"):
        raise ValueError("The nightly source checkout differs or contains local changes")
    event = os.environ.get("GITHUB_EVENT_NAME")
    if event not in {"pull_request", "workflow_dispatch", "schedule", "push"}:
        raise ValueError("The nightly event is unsupported")
    publish = event != "pull_request" and os.environ.get("GITHUB_REF") == "refs/heads/main"
    if publish:
        _git("merge-base", "--is-ancestor", source, "refs/remotes/origin/main")
        choose_source(source)
    if event == "pull_request":
        data = _read_json(os.environ["GITHUB_EVENT_PATH"], maximum=1024 ** 2)
        request = data["pull_request"]
        if _sha(request["head"]["sha"], "pull-request head") != source:
            raise ValueError("The nightly source differs from the pull-request head")
        base = _sha(os.environ.get("BASE_SHA"), "pull-request base")
        if base != request["base"]["sha"]:
            raise ValueError("The nightly base differs from the pull-request base")
    else:
        base = _sha(_git("rev-parse", source + "^"), "base")
    root = Path(_git("rev-parse", "--show-toplevel")).resolve()
    output = Path(output).resolve()
    if output.is_relative_to(root) or output.exists():
        raise ValueError("The nightly plan needs a fresh path outside the source checkout")
    match = re.search(
        r'(?ms)^\[workspace\.package\]\s*\n(?:(?!\[)[^\n]*\n)*?version\s*=\s*"([^"\n]+)"',
        (root / "Cargo.toml").read_text(),
    )
    core = match.group(1) if match else None
    if not isinstance(core, str) or not re.fullmatch(CORE_VERSION, core):
        raise ValueError("The workspace version is not a numeric release core")
    date = datetime.now(timezone.utc).strftime("%Y%m%d")
    epoch = int(_git("show", "-s", "--format=%ct", source))
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    if not re.fullmatch(r"[0-9]+", run_id) or os.environ.get("GITHUB_SERVER_URL") != "https://github.com":
        raise ValueError("The nightly run identity is invalid")
    plan = {"repository": REPOSITORY, "event_name": event, "source": source,
            "version": f"{core}-nightly.{date}.g{source[:9]}", "tag": f"nightly-{date}-{source[:9]}",
            "epoch": epoch, "base": base, "publish": publish,
            "run_url": f"https://github.com/{REPOSITORY}/actions/runs/{run_id}"}
    encoded = json.dumps(plan, indent=2, sort_keys=True) + "\n"
    if len(encoded.encode()) > MAX_PLAN_BYTES:
        raise ValueError("The nightly plan exceeds its bound")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x") as target:
        target.write(encoded)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as target:
        for name in ("source", "version", "tag", "epoch", "base", "publish"):
            value = str(plan[name]).lower() if type(plan[name]) is bool else str(plan[name])
            target.write(f"{name}={value}\n")
    return plan


def _latest_checks(source):
    latest, seen = {}, 0
    for page in range(1, MAX_CHECK_PAGES + 1):
        result = gh_json(f"repos/{REPOSITORY}/commits/{source}/check-runs"
                         f"?filter=all&per_page={CHECKS_PER_PAGE}&page={page}")
        rows, total = result["check_runs"], result["total_count"]
        if (not isinstance(rows, list) or len(rows) > CHECKS_PER_PAGE
                or type(total) is not int or not 0 <= total <= MAX_CHECK_PAGES * CHECKS_PER_PAGE):
            raise ValueError("The exact-source check list exceeds its bound")
        for check in rows:
            if check.get("head_sha") != source:
                raise ValueError("A check result belongs to another source")
            if check.get("name") not in CHECKS or check.get("app", {}).get("id") != ACTIONS_APP_ID:
                continue
            identity = check["id"]
            if type(identity) is not int or identity <= 0:
                raise ValueError("An exact-source check identity is invalid")
            previous = latest.get(check["name"])
            if previous is None or identity > previous["id"]:
                latest[check["name"]] = check
        seen += len(rows)
        if seen >= total:
            return latest
        if not rows:
            raise ValueError("The exact-source check list ended before its reported count")
    raise ValueError("The exact-source check list did not finish within its bound")


def _workflow_runs(source):
    """The newest workflow run of each gate workflow at one exact source."""
    result = gh_json(f"repos/{REPOSITORY}/actions/runs?head_sha={source}&per_page=100")
    rows = result["workflow_runs"]
    if not isinstance(rows, list) or len(rows) > 100:
        raise ValueError("The exact-source workflow run list exceeds its bound")
    wanted, latest = set(GATE_WORKFLOWS.values()), {}
    for run in rows:
        if run.get("head_sha") != source:
            raise ValueError("A workflow run belongs to another source")
        file = str(run.get("path", "")).rsplit("/", 1)[-1]
        if file not in wanted or not str(run.get("path", "")).startswith(".github/workflows/"):
            continue
        identity = run["id"]
        if type(identity) is not int or identity <= 0:
            raise ValueError("An exact-source workflow run identity is invalid")
        if file not in latest or identity > latest[file]["id"]:
            latest[file] = run
    return latest


def classify_gate(check, run):
    """One gate's state from its newest check run and its workflow's newest run at one source.

    passed: the check succeeded. running: a check or workflow run is queued or in progress.
    dead: the check or the workflow run ended without success (cancelled, failure, timed_out, skipped,
    and so on). It will not finish by itself. never_started: no workflow run exists yet (or its run
    succeeded and reported no check). A newer check run of the same name replaces an older one, so a
    rerun that succeeds replaces the cancelled attempt, and a rerun that is still running is awaited.
    """
    if check is not None:
        if check.get("status") != "completed":
            return {"state": "running", "conclusion": check.get("status"), "url": check.get("html_url")}
        if check.get("conclusion") == "success":
            return {"state": "passed", "conclusion": "success", "url": check.get("html_url")}
        return {"state": "dead", "conclusion": check.get("conclusion"), "url": check.get("html_url"), "kind": "check"}
    if run is None:
        return {"state": "never_started", "conclusion": None, "url": None}
    if run.get("status") != "completed":
        return {"state": "running", "conclusion": run.get("status"), "url": run.get("html_url")}
    if run.get("conclusion") == "success":
        return {"state": "never_started", "conclusion": "success (no check reported)", "url": run.get("html_url")}
    return {"state": "dead", "conclusion": run.get("conclusion"), "url": run.get("html_url"), "kind": "workflow run"}


def classify_gates(source):
    """Classify every gate at one exact source from its check runs and workflow runs."""
    latest = _latest_checks(source)
    runs = {} if all(name in latest and latest[name].get("status") == "completed"
                     and latest[name].get("conclusion") == "success" for name in CHECKS) else _workflow_runs(source)
    return {name: classify_gate(latest.get(name), runs.get(GATE_WORKFLOWS[name])) for name in CHECKS}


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


# Keep the release wait within the 7200s cap below.
RELEASE_GATE_WAIT_SECONDS = 5400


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
        states = classify_gates(source)
        failure = dead_gates(source, states)
        if failure is not None:
            summary(f"### Exact-source gates for `{source}`\n\n```\n{table(states)}\n```\n")
            raise failure
        if all(value["state"] == "passed" for value in states.values()):
            latest = _latest_checks(source)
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("--output", type=Path, required=True)
    gates = commands.add_parser("gates")
    gates.add_argument("--plan", type=Path, required=True)
    gates.add_argument("--wait-seconds", type=int, default=RELEASE_GATE_WAIT_SECONDS)
    dry = commands.add_parser("dry-run")
    dry.add_argument("--pr-head", required=True)
    args = parser.parse_args()
    if args.command == "dry-run":
        result = dry_run(args.pr_head)
    else:
        result = (make_plan(args.output) if args.command == "plan"
                  else wait_gates(load_plan(args.plan), args.wait_seconds))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
