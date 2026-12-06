"""Resolve which app commits a stable plan freezes and proves."""

from __future__ import annotations

import base64
import json
from pathlib import Path
import re
import time
from urllib.error import HTTPError

from gh_include import _http_envelope
from nightly_plan import ACTIONS_APP_ID, MetadataError, _capture

TAP = "EdgeVector/homebrew-lastdb"
APPS = ("brain", "lastsecrets")
PROFILE = Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json"


def surface():
    # ci-required keeps this file equal to the Rust constants (scripts/lints/api_surface.py).
    return json.loads(Path("contracts/snapshots/lastdb-api-surface.json").read_text())


def download(url, limit=2 * 1024 ** 2):
    import urllib.request
    with urllib.request.urlopen(url, timeout=30) as response:
        raw = response.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("Registry response exceeds the signed-list bound")
    return raw


def catalog(api_version):
    """Read the signed stable list for one app API version."""
    import hashlib
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    prod = json.loads(PROFILE.read_text())["environments"]["prod"]
    base = prod["registry_index"]
    path = f"{base}/stable/api/{api_version}/releases.signed.json"
    grammar = 2
    try:
        bundle = json.loads(download(path, limit=3 * 1024 ** 2))
        raw = base64.b64decode(bundle["payload"], validate=True)
        if len(raw) > 2 * 1024 ** 2:
            raise ValueError("Decoded registry catalogue exceeds 2 MiB")
        envelope = bundle["signature"]
    except HTTPError as error:
        if error.code not in (403, 404):
            raise
        path = f"{base}/stable/api/{api_version}.json"
        grammar = 1
        raw = download(path)
        envelope = json.loads(download(f"{path}.sig"))
    digest = hashlib.sha256(raw).hexdigest()
    key = base64.b64decode(prod["registry_list_key"], validate=True)
    if (envelope.get("alg") != "ed25519" or envelope.get("payload_sha256") != digest
            or envelope.get("key_id") != hashlib.sha256(key).hexdigest()):
        raise ValueError("Invalid registry list signature envelope")
    Ed25519PublicKey.from_public_bytes(key).verify(
        base64.b64decode(envelope["sig"], validate=True), digest.encode())
    listing = json.loads(raw)
    if (listing.get("api_version") != api_version or listing.get("channel") != "stable"
            or listing.get("list_version") != grammar):
        raise ValueError("Registry list belongs to another interface")
    return listing


def listed_apps(api_version):
    """The newest listed commit of each app in the signed stable list for one app API version."""
    outbox = re.search(r"pub const CURRENT_OUTBOX_FORMAT_VERSION: u32 = ([0-9]+);",
                       Path("contracts/lastdb_api/src/version.rs").read_text())
    if outbox is None:
        raise ValueError("The source has no definite outbox interface")
    try:
        listing = catalog(api_version)
    except HTTPError as error:
        if error.code not in (403, 404):
            raise
        listing = {"apps": []}
    result = {}
    for app in APPS:
        entries = [row for row in listing["apps"] if row.get("app_id") == app and row.get("status") == "listed"
                   and row.get("source") == f"https://github.com/EdgeVector/{app}.git"
                   and row.get("outbox_format_version") in (None, int(outbox[1]))]
        if entries:
            result[app] = max(entries, key=lambda row: row["published_at"])["sha"]
    return result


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
    if not path.startswith(("repos/EdgeVector/lastdb/", "repos/" + TAP + "/",
                            *(f"repos/EdgeVector/{app}/" for app in APPS))):
        raise ValueError("Release request outside the fixed repositories")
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


def app_sources():
    """Freeze each app at a listed commit that declares dependencies, else main tip.

    `lastdb app publish --prepare` requires manifest `dependencies`. Older signed
    listings omit that field, so they cannot be re-declared; use main until a
    listing that carries `dependencies` is published.
    """
    api_version = surface()["app_api_version"]
    listed = listed_apps(api_version)
    try:
        rows = catalog(api_version).get("apps", [])
    except HTTPError as error:
        if error.code not in (403, 404):
            raise
        rows = []
    result = {}
    for app in APPS:
        sha = listed.get(app)
        if sha is not None:
            row = next((item for item in rows if item.get("app_id") == app and item.get("sha") == sha), None)
            if not isinstance((row or {}).get("dependencies"), (list, dict)):
                sha = None
        result[app] = sha or api(f"repos/EdgeVector/{app}/commits/main")["sha"]
    return result


TAP_REQUIRED_GATES = {
    "ci-required": "ci-required.yml",
    "generated-evidence": "generated-evidence.yml",
}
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


def installed_app_sources(current):
    """App commits still listed across MIN_SUPPORTED_APP_API_VERSION..APP_API_VERSION."""
    versions = surface()
    result = {}
    for api_version in range(
        versions["min_supported_app_api_version"], versions["app_api_version"] + 1
    ):
        listed = listed_apps(api_version)
        if len(listed) == len(APPS) and listed != current and listed not in result.values():
            result[str(api_version)] = listed
    return result
