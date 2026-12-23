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
import urllib.parse

from gh_include import _http_envelope, _http_envelope_with_status, _retry_after_seconds, _uint


REPOSITORY = "EdgeVector/lastdb"
ACTIONS_APP_ID = 15368
CHECKS = ("ci-required", "benchmark-complete", "log-sync-proofs-complete",
          "CodeQL security (actions)", "CodeQL security (python)", "CodeQL security (rust)",
          "CodeQL security (ruby)", "CodeQL security (javascript-typescript)")
SHA = re.compile(r"[0-9a-f]{40}\Z")
CHECK_RUN_ID = re.compile(rf"\Ahttps://github\.com/{re.escape(REPOSITORY)}/actions/runs/([0-9]+)(?:/|\Z)")
CORE_VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
MAX_API_BYTES, MAX_ERROR_BYTES, MAX_PLAN_BYTES = 4 * 1024 ** 2, 64 * 1024, 16 * 1024
MAX_CHECK_PAGES, CHECKS_PER_PAGE = 10, 100
# Keep the release gate wait within the 7200s cap in nightly_gates.wait_gates.
RELEASE_GATE_WAIT_SECONDS = 5400


class MetadataError(RuntimeError):
    """A failed metadata command with numeric status and GitHub's own error message, if any.

    The message is the `message` field of the API's JSON error body (for example "Resource not
    accessible by integration"), bounded and limited to printable text. Child stderr is never shown.
    `reset_at` is the `X-RateLimit-Reset` epoch when that header was present. `retry_after` is an
    integer `Retry-After` delay in seconds (from delta-seconds or HTTP-date) when present.
    `ratelimit_remaining` is the `X-RateLimit-Remaining` count when present.
    """

    def __init__(self, exit_code, http_status=None, message=None, reset_at=None, retry_after=None,
                 ratelimit_remaining=None):
        if type(exit_code) is not int:
            raise ValueError("The metadata exit code is invalid")
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise ValueError("The metadata HTTP status is invalid")
        if reset_at is not None and (type(reset_at) is not int or reset_at < 0):
            raise ValueError("The metadata rate-limit reset is invalid")
        if retry_after is not None and (type(retry_after) is not int or retry_after < 0):
            raise ValueError("The metadata rate-limit delay is invalid")
        if ratelimit_remaining is not None and (type(ratelimit_remaining) is not int or ratelimit_remaining < 0):
            raise ValueError("The metadata rate-limit remaining count is invalid")
        self.http_status = http_status
        self.message = message
        self.reset_at = reset_at
        self.retry_after = retry_after
        self.ratelimit_remaining = ratelimit_remaining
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


def _metadata_error(out, err, code):
    statuses = re.findall(rb"\bHTTP ([1-5][0-9]{2})\b", err)
    envelope_status, headers, body = _http_envelope_with_status(out)
    http_status = int(statuses[-1]) if statuses else envelope_status
    reason = _api_message(body) or _api_message(err)
    fields = headers or {}
    return MetadataError(code, http_status, reason, _uint(fields.get("x-ratelimit-reset")),
                         _retry_after_seconds(fields.get("retry-after")),
                         _uint(fields.get("x-ratelimit-remaining")))


def _capture(command, body=b"", timeout=45, env=None):
    """Read bounded child output without exposing its stderr or environment."""
    streams, buffers = selectors.DefaultSelector(), {"out": bytearray(), "err": bytearray()}
    process = None
    try:
        with tempfile.TemporaryFile() as source:
            source.write(body)
            source.seek(0)
            process = subprocess.Popen(command, stdin=source, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, env=env)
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
                raise _metadata_error(buffers["out"], buffers["err"], code)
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
    command = ["gh", "api", "--include", "--hostname", "github.com", "--method", method,
               "--header", "Accept: application/vnd.github+json",
               "--header", "X-GitHub-Api-Version: 2022-11-28", endpoint]
    if payload is not None:
        command += ["--input", "-"]
    output = _capture(command, body)
    headers, payload_bytes = _http_envelope(output.encode("utf-8"))
    text = output if headers is None else payload_bytes.decode("utf-8")
    return json.loads(text) if text.strip() else None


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
            or type(plan.get("publish")) is not bool
            or type(plan.get("dev_only")) is not bool):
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
    if plan["dev_only"] and (plan["event_name"] != "workflow_dispatch" or not plan["publish"]):
        raise ValueError("A DEV-only nightly needs a protected main dispatch")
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
    dev_only = os.environ.get("NIGHTLY_DEV_ONLY", "false")
    if dev_only not in {"false", "true"}:
        raise ValueError("Unknown nightly distribution scope")
    if dev_only == "true" and (not publish or event != "workflow_dispatch"
                               or os.environ.get("GITHUB_REF_PROTECTED") != "true"):
        raise ValueError("A DEV-only nightly needs a protected main dispatch")
    if publish:
        _git("merge-base", "--is-ancestor", source, "refs/remotes/origin/main")
        from nightly_gates import choose_source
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
            "epoch": epoch, "base": base, "publish": publish, "dev_only": dev_only == "true",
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


def _check_run_workflow_id(check):
    match = CHECK_RUN_ID.match(str(check.get("html_url", "")))
    return int(match[1]) if match else None


def _better_check(candidate, previous):
    """Prefer any already-passed check over a later non-success check (e.g. scheduled CodeQL)."""
    if previous is None:
        return True
    cand_ok = candidate.get("status") == "completed" and candidate.get("conclusion") == "success"
    prev_ok = previous.get("status") == "completed" and previous.get("conclusion") == "success"
    if cand_ok != prev_ok:
        return cand_ok
    return candidate["id"] > previous["id"]


def _query_check_runs(source, query, names, ignored_run_ids):
    found, seen = {}, 0
    for page in range(1, MAX_CHECK_PAGES + 1):
        result = gh_json(
            f"repos/{REPOSITORY}/commits/{source}/check-runs"
            f"?{query}&per_page={CHECKS_PER_PAGE}&page={page}"
        )
        rows, total = result["check_runs"], result["total_count"]
        if (not isinstance(rows, list) or len(rows) > CHECKS_PER_PAGE
                or type(total) is not int or not 0 <= total <= MAX_CHECK_PAGES * CHECKS_PER_PAGE):
            raise ValueError("The exact-source check list exceeds its bound")
        for check in rows:
            if check.get("head_sha") != source:
                raise ValueError("A check result belongs to another source")
            name = check.get("name")
            if name not in names or check.get("app", {}).get("id") != ACTIONS_APP_ID:
                continue
            identity = check["id"]
            if type(identity) is not int or identity <= 0:
                raise ValueError("An exact-source check identity is invalid")
            if _check_run_workflow_id(check) in ignored_run_ids:
                continue
            if _better_check(check, found.get(name)):
                found[name] = check
        seen += len(rows)
        if seen >= total:
            return found
        if not rows:
            raise ValueError("The exact-source check list ended before its reported count")
    raise ValueError("The exact-source check list did not finish within its bound")


def _latest_checks(source, ignored_run_ids=frozenset(), single_run_checks=frozenset(), expected_run_ids=None):
    # Query filter=latest first so hourly node-rollout check runs on an idle main tip
    # collapse to one row per check name instead of overflowing the 1000-check bound.
    raw_latest = _query_check_runs(source, "filter=latest", CHECKS, frozenset())
    latest = {}
    for name in CHECKS:
        check = raw_latest.get(name)
        if check is None:
            continue
        run_id = _check_run_workflow_id(check)
        passed = check.get("status") == "completed" and check.get("conclusion") == "success"
        needs_history = (
            run_id in ignored_run_ids
            or (
                not passed
                and (
                    name not in single_run_checks
                    or (expected_run_ids is not None and run_id != expected_run_ids.get(name))
                )
            )
        )
        if needs_history:
            encoded = urllib.parse.quote(name, safe="")
            history = _query_check_runs(source, f"check_name={encoded}&filter=all", (name,), ignored_run_ids)
            if name in history:
                latest[name] = history[name]
        else:
            latest[name] = check
    return latest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("--output", type=Path, required=True)
    gates = commands.add_parser("gates")
    gates.add_argument("--plan", type=Path, required=True)
    gates.add_argument("--wait-seconds", type=int, default=RELEASE_GATE_WAIT_SECONDS)
    args = parser.parse_args()
    if args.command == "plan":
        result = make_plan(args.output)
    else:
        from nightly_gates import wait_gates
        result = wait_gates(load_plan(args.plan), args.wait_seconds)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
