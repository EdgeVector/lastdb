"""GitHub API and Homebrew tap helpers of a stable release."""

from __future__ import annotations

import json
import os
import time

from gh_include import _http_envelope
from nightly_plan import ACTIONS_APP_ID, MetadataError, _capture

TAP = "EdgeVector/homebrew-lastdb"

# The publish job allows 105 minutes. The Homebrew gate poll uses this same bound.
HOMEBREW_POLL_SECONDS = 95 * 60
_RATE_LIMIT_DEADLINE = None
_BACKOFF_SECONDS = (15, 30, 60, 120)


def retry_rate_limits_for(seconds):
    """Wait out GitHub 403/429 rate limits until this many seconds from now.

    Only the stable publish job opts in. Its Homebrew poll already stops at 95 minutes,
    inside the job's 105 minute timeout. Every other caller still fails on the first limit.
    Returns the shared monotonic deadline.
    """
    global _RATE_LIMIT_DEADLINE
    if type(seconds) is not int or seconds < 0:
        raise ValueError("The rate-limit retry bound is invalid")
    _RATE_LIMIT_DEADLINE = time.monotonic() + seconds
    return _RATE_LIMIT_DEADLINE


def rate_limit_deadline():
    """Return the active monotonic rate-limit retry deadline, or None."""
    return _RATE_LIMIT_DEADLINE


def _is_rate_limit_error(error):
    if not isinstance(error, MetadataError):
        return False
    if error.http_status == 429:
        return True
    if error.http_status != 403:
        return False
    if error.ratelimit_remaining == 0 or error.retry_after is not None:
        return True
    lower = (error.message or "").lower()
    return "rate limit" in lower or "abuse detection" in lower


def _rate_limit_wait(error, attempt):
    """Seconds to sleep, or None when this failure must propagate."""
    if _RATE_LIMIT_DEADLINE is None or not _is_rate_limit_error(error):
        return None
    backoff = float(_BACKOFF_SECONDS[min(attempt, len(_BACKOFF_SECONDS) - 1)])
    # Always prefer Retry-After over X-RateLimit-Reset whenever present.
    if error.retry_after is not None:
        wait = float(error.retry_after) if error.retry_after > 0 else backoff
    elif error.reset_at is not None:
        wait = max(backoff, error.reset_at - time.time() + 1)
    else:
        wait = backoff
    wait = max(1.0, wait)
    if time.monotonic() + wait > _RATE_LIMIT_DEADLINE:
        return None
    return wait


def run_with_rate_limit_retries(action, label="GitHub API"):
    """Run `action`, retrying GitHub rate limits inside the shared monotonic deadline."""
    attempt = 0
    while True:
        try:
            return action()
        except MetadataError as error:
            wait = _rate_limit_wait(error, attempt)
            if wait is None:
                raise
            print(f"{label} rate limit (HTTP {error.http_status}); waiting {wait:.0f}s", flush=True)
            time.sleep(wait)
            attempt += 1


def _response_json(text):
    headers, body = _http_envelope(text.encode("utf-8"))
    payload = text if headers is None else body.decode("utf-8")
    return json.loads(payload or "null")


def api(path, method="GET", payload=None):
    if not path.startswith(("repos/EdgeVector/lastdb/", "repos/" + TAP + "/")):
        raise ValueError("Release request outside the fixed repositories")
    if method != "GET" and not path.startswith("repos/" + os.environ.get("GITHUB_REPOSITORY", "") + "/"):
        raise ValueError("Release REST writes must use the target repository's own workflow token")
    # `--include` retains X-RateLimit-Reset, X-RateLimit-Remaining and Retry-After on limited replies.
    cmd = ["gh", "api", "--include", "--method", method, path]
    body = b""
    if payload is not None:
        cmd += ["--input", "-"]
        body = json.dumps(payload).encode()
    return _response_json(run_with_rate_limit_retries(lambda: _capture(cmd, body)))


def tap_release_for_tag(tag):
    """Look up a tap release by tag first, then paginate releases for drafts."""
    try:
        return api(f"repos/{TAP}/releases/tags/{tag}")
    except MetadataError as error:
        if error.http_status != 404:
            raise
    matches = []
    for page in range(1, 11):
        rows = api(f"repos/{TAP}/releases?per_page=100&page={page}")
        if not isinstance(rows, list) or len(rows) > 100 or any(not isinstance(row, dict) for row in rows):
            raise ValueError("The tap release lookup exceeds its page bound")
        matches.extend(row for row in rows if row.get("tag_name") == tag)
        if len(matches) > 1:
            raise ValueError("The stable release tag has more than one release")
        if len(rows) < 100:
            return matches[0] if matches else None
    raise ValueError("The tap release lookup exceeds its history bound")


def upload_tap_asset(release_id, tag, path, checksum):
    """Upload one release asset with rate-limit retries and partial starter-asset cleanup."""
    if os.environ.get("GITHUB_REPOSITORY") != TAP:
        raise ValueError("Only the tap-owned workflow uploads tap release assets")
    size = path.stat().st_size
    first_try = True

    def attempt():
        nonlocal first_try
        if not first_try:
            current = api(f"repos/{TAP}/releases/{release_id}")
            for row in current.get("assets", []):
                if row.get("name") != path.name:
                    continue
                if row.get("state") == "starter":
                    api(f'repos/{TAP}/releases/assets/{row["id"]}', "DELETE")
                elif (row.get("state") == "uploaded" and row.get("digest") == "sha256:" + checksum
                        and row.get("size") == size):
                    return
                else:
                    raise ValueError("An existing release asset differs from the smoke-tested bytes")
        first_try = False
        _capture(["gh", "release", "upload", tag, str(path), "--repo", TAP], timeout=300)

    run_with_rate_limit_retries(attempt, f"GitHub release upload ({path.name})")


TAP_REQUIRED_GATES = {
    "ci-required": "ci-required.yml",
    "generated-evidence": "generated-evidence.yml",
}


def tap_gates_pass(head_sha):
    checks = api(f"repos/{TAP}/commits/{head_sha}/check-runs?filter=latest&per_page=100").get("check_runs", [])
    latest = {}
    for check in checks:
        if check.get("app", {}).get("id") == ACTIONS_APP_ID:
            name = check.get("name")
            if name not in latest or check["id"] > latest[name]["id"]:
                latest[name] = check
    return all(name in latest and latest[name].get("status") == "completed"
               and latest[name].get("conclusion") == "success" for name in TAP_REQUIRED_GATES)
FAILED_CHECK_CONCLUSIONS = frozenset(
    {"failure", "timed_out", "cancelled", "action_required", "startup_failure", "stale"}
)


def _is_transient_api_error(error, deadline=None):
    limit = deadline if deadline is not None else rate_limit_deadline()
    if limit is not None and time.monotonic() >= limit:
        return False
    if isinstance(error, MetadataError):
        if error.http_status == 429:
            return limit is None
        return error.http_status is None or 500 <= error.http_status <= 599
    return isinstance(error, RuntimeError) and "exceeded its timeout" in str(error)


def _failed_tap_gates(head_sha):
    """Return descriptions of required Homebrew PR gates that finished without passing."""
    # Query check-runs before actions/runs so an active or just-succeeded rerun observed in
    # actions/runs always supersedes an older failed check run from the previous attempt.
    check_rows = api(f"repos/{TAP}/commits/{head_sha}/check-runs?filter=latest&per_page=100").get("check_runs", [])
    latest_checks = {}
    for check in check_rows:
        if check.get("app", {}).get("id") != ACTIONS_APP_ID:
            continue
        name = check.get("name")
        if name and (name not in latest_checks or check["id"] > latest_checks[name]["id"]):
            latest_checks[name] = check
    runs = api(f"repos/{TAP}/actions/runs?head_sha={head_sha}&per_page=100").get("workflow_runs", [])
    latest_runs = {}
    for run in runs:
        if run.get("head_sha") != head_sha or run.get("event") == "schedule":
            continue
        path = str(run.get("path", ""))
        if not path.startswith(".github/workflows/"):
            continue
        wf_file = path.rsplit("/", 1)[-1]
        if wf_file not in latest_runs or run["id"] > latest_runs[wf_file]["id"]:
            latest_runs[wf_file] = run
    ok_or_active_runs = {
        str(run["id"]) for run in latest_runs.values()
        if run.get("status") != "completed" or run.get("conclusion") == "success"
    }
    failed_gates = []
    for gate, wf_file in TAP_REQUIRED_GATES.items():
        check, run = latest_checks.get(gate), latest_runs.get(wf_file)
        if check and check.get("status") == "completed" and check.get("conclusion") == "success":
            continue
        if run is not None and (run.get("status") != "completed" or run.get("conclusion") == "success"):
            continue
        if check and check.get("status") != "completed":
            continue
        if check and check.get("status") == "completed" and check.get("conclusion") != "success":
            failed_gates.append(f'{gate} ({check.get("conclusion")}: {check.get("html_url")})')
        elif run is not None and run.get("status") == "completed" and run.get("conclusion") != "success":
            failed_gates.append(f'{gate} workflow {wf_file} ({run.get("conclusion")}: {run.get("html_url")})')
    if not failed_gates:
        return []
    for name, check in sorted(latest_checks.items()):
        if name in TAP_REQUIRED_GATES:
            continue
        if check.get("status") != "completed" or check.get("conclusion") not in FAILED_CHECK_CONCLUSIONS:
            continue
        url = str(check.get("html_url", ""))
        if any(f"/actions/runs/{run_id}/" in url for run_id in ok_or_active_runs):
            continue
        failed_gates.append(f'{name} ({check["conclusion"]}: {url})')
    return failed_gates


TAP_PR_TOKEN_ENV = "TAP_PR_TOKEN"


def _tap_pr_env():
    """Return a child env carrying TAP_PR_TOKEN strictly for tap PR creation/auto-merge."""
    if os.environ.get("GITHUB_REPOSITORY") != TAP:
        return None
    token = os.environ.get(TAP_PR_TOKEN_ENV, "").strip()
    if not token:
        return None
    if any(char.isspace() for char in token):
        raise ValueError("TAP_PR_TOKEN must not contain whitespace")
    env = {key: value for key, value in os.environ.items() if key != "GITHUB_TOKEN"}
    env["GH_TOKEN"] = token
    return env


def open_tap_pr(plan, commit):
    """Create the verified tap formula PR once using TAP_PR_TOKEN so pull_request CI runs."""
    env = _tap_pr_env()
    if env is None:
        return None
    from stable_candidate import candidate_tag
    branch = "stable/" + plan["version"]
    body = (
        f'Promote smoke-tested LastDB {plan["version"]}\n\n'
        f'LastDB-Publisher: v1\n'
        f'Source: {plan["source"]}\n'
        f'Validation: {plan["run_url"]}\n'
        f'Candidate: {candidate_tag(plan)}\n\n'
        "Automated formula promotion from the verified signed native candidate. "
        "Normal Homebrew PR gates (`ci-required` and `generated-evidence`) and "
        "post-promotion qualification remain required before stable promotion.\n"
    )
    payload = {
        "title": f'Promote smoke-tested LastDB {plan["version"]}',
        "head": branch,
        "base": "main",
        "body": body,
    }
    cmd = ["gh", "api", "--include", "--method", "POST", f"repos/{TAP}/pulls", "--input", "-"]
    try:
        raw = run_with_rate_limit_retries(
            lambda: _capture(cmd, json.dumps(payload).encode(), env=env),
            "Homebrew formula PR create",
        )
    except MetadataError as error:
        if error.http_status == 422:
            return None
        raise
    created = _response_json(raw)
    if not isinstance(created, dict) or (created.get("head") or {}).get("sha") != commit:
        raise ValueError("Created formula PR differs from the verified candidate commit")
    return created


def _merge_if_gates_pass(number, commit, env):
    if not tap_gates_pass(commit):
        return False
    merge_cmd = ["gh", "api", "--include", "--method", "PUT",
                 f"repos/{TAP}/pulls/{number}/merge", "--input", "-"]
    merge_body = json.dumps({"merge_method": "squash", "sha": commit}).encode()
    try:
        run_with_rate_limit_retries(
            lambda: _capture(merge_cmd, merge_body, env=env),
            "Homebrew formula PR merge",
        )
    except MetadataError as error:
        if error.http_status in (405, 409):
            return False
        raise
    return True


def arm_tap_pr_auto_merge(pull, commit):
    """Arm squash auto-merge via GraphQL once; fall back to exact-SHA merge if already clean."""
    env = _tap_pr_env()
    if env is None:
        return False
    node_id = pull.get("node_id")
    number = pull.get("number")
    if not isinstance(node_id, str) or not node_id or type(number) is not int or number <= 0:
        raise ValueError("Formula PR metadata is missing node_id or number")
    query = (
        "mutation($id: ID!) { "
        "enablePullRequestAutoMerge(input: {pullRequestId: $id, mergeMethod: SQUASH}) "
        "{ pullRequest { number autoMergeRequest { enabledAt } } } }"
    )
    gql_payload = json.dumps({"query": query, "variables": {"id": node_id}}).encode()
    cmd = ["gh", "api", "--include", "graphql", "--input", "-"]
    try:
        raw = run_with_rate_limit_retries(
            lambda: _capture(cmd, gql_payload, env=env),
            "Homebrew formula PR auto-merge",
        )
        reply = _response_json(raw)
    except MetadataError as error:
        msg = (error.message or "").lower()
        if "already enabled" in msg:
            return True
        if "clean status" in msg:
            return _merge_if_gates_pass(number, commit, env)
        return False
    errors = reply.get("errors") if isinstance(reply, dict) else None
    if not errors:
        return True
    joined = " ".join(str(item.get("message", "")) for item in errors if isinstance(item, dict)).lower()
    if "already enabled" in joined:
        return True
    if "clean status" in joined:
        return _merge_if_gates_pass(number, commit, env)
    return False
