#!/usr/bin/env python3
"""Open or update one issue per scheduled workflow, and close it after success."""

import json
import math
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from harness import NoRedirect, summary_line  # noqa: E402

REPOSITORY = "EdgeVector/lastdb"
ASSIGNEE = "shiba4life"
LABEL = "scheduled-failure"
MARKER = "lastdb-scheduled-failure"
WORKFLOWS = {
    "bench.yml": "LastDB benchmarks",
    "cloud-backup-daily.yml": "Daily cloud recovery check",
    "codeql.yml": "CodeQL",
    "nightly-release.yml": "Nightly LastDB release",
    "node-rollout.yml": "Node release rollout",
    "stable-first-hour.yml": "Stable first hour",
    "stable-release.yml": "Stable Homebrew release",
}
RESULTS = {"success", "failure", "cancelled", "skipped"}
MAX_BODY = 1024 * 1024
# Four tries. The three waits are 0.5s, 1s, and 2s, under about 4s altogether.
# A numeric Retry-After replaces one wait only when it is at most 2s, and the
# sum of the waits stays inside that same budget.
CALL_BACKOFF = (0.5, 1.0, 2.0)
CALL_ATTEMPTS = len(CALL_BACKOFF) + 1
CALL_WAIT_BUDGET = sum(CALL_BACKOFF)


def conclusion(results):
    if any(item == "failure" for item in results):
        return "failure"
    if any(item == "cancelled" for item in results) or "success" not in results:
        return "ignored"
    if all(item in ("success", "skipped") for item in results):
        return "success"
    return "ignored"


def parse_results(raw):
    items = raw.split()
    if any(item not in RESULTS for item in items):
        raise SystemExit("notify_job_result")
    return items


def marker(workflow_file):
    return f"<!-- {MARKER}:{workflow_file} -->"


def run_context():
    server = os.environ.get("GITHUB_SERVER_URL", "")
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    sha = os.environ.get("GITHUB_SHA", "")
    event = os.environ.get("GITHUB_EVENT_NAME", "")
    if (server != "https://github.com" or repository != REPOSITORY
            or not re.fullmatch(r"[1-9][0-9]{0,19}", run_id)
            or not re.fullmatch(r"[0-9a-f]{40}", sha)
            or event not in {"schedule", "push", "workflow_dispatch"}):
        raise SystemExit("notify_run_identity")
    return {"url": f"{server}/{repository}/actions/runs/{run_id}", "sha": sha, "event": event}


def retryable_status(code):
    return code == 429 or 500 <= code <= 599


def retry_after_seconds(error):
    headers = error.headers
    raw = headers.get("Retry-After") if headers is not None else None
    text = str(raw).strip() if raw is not None else ""
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        return None
    if not math.isfinite(seconds) or seconds < 0 or seconds > CALL_BACKOFF[-1]:
        return None
    return seconds


def pause_retry(waited, attempt, error):
    delay = CALL_BACKOFF[attempt]
    if error is not None:
        hinted = retry_after_seconds(error)
        if hinted is not None:
            delay = hinted
    delay = min(delay, max(0.0, CALL_WAIT_BUDGET - waited))
    if delay > 0:
        time.sleep(delay)
    return waited + delay


class GitHub:
    def __init__(self, value):
        if not 0 < len(value) <= 4096 or any(ord(char) < 33 or ord(char) > 126 for char in value):
            raise SystemExit("notify_token")
        self.calls = 0
        self.opener = build_opener(NoRedirect(SystemExit("notify_github_redirect")))
        self.headers = {
            "Authorization": "Bearer " + value,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        }

    def call(self, method, path, payload=None, *, missing=False, exists=False):
        if not path.startswith("/") or ".." in path or path.startswith("//"):
            raise SystemExit("notify_github_path")
        self.calls += 1
        if self.calls > 30:
            raise SystemExit("notify_github_call_bound")
        data = None if payload is None else json.dumps(payload).encode()
        if data is not None and len(data) > 65536:
            raise SystemExit("notify_github_payload")
        url = "https://api.github.com/repos/" + REPOSITORY + path
        waited = 0.0
        for attempt in range(CALL_ATTEMPTS):
            request = Request(url, data=data, headers=self.headers, method=method)
            try:
                with self.opener.open(request, timeout=20) as response:
                    raw = response.read(MAX_BODY + 1)
                    if response.status not in (200, 201) or len(raw) > MAX_BODY:
                        raise SystemExit("notify_github_response")
            except HTTPError as error:
                error.read(4096)
                error.close()
                if error.code == 404 and missing:
                    return None
                if error.code == 422 and exists:
                    return None
                if attempt + 1 == CALL_ATTEMPTS or not retryable_status(error.code):
                    raise SystemExit("notify_github_http_" + str(error.code)) from None
                waited = pause_retry(waited, attempt, error)
            except (URLError, TimeoutError, OSError):
                if attempt + 1 == CALL_ATTEMPTS:
                    raise SystemExit("notify_github_transport") from None
                waited = pause_retry(waited, attempt, None)
            else:
                if not raw.strip():
                    return None
                try:
                    return json.loads(raw)
                except ValueError:
                    raise SystemExit("notify_github_json") from None
        raise SystemExit("notify_github_transport") from None


def ensure_label(api):
    if api.call("GET", "/labels/" + LABEL, missing=True) is None:
        api.call("POST", "/labels", {
            "name": LABEL, "color": "b60205",
            "description": "Open while a scheduled workflow is failing"}, exists=True)


def listed_issues(api):
    found = []
    for page in range(1, 4):
        batch = api.call("GET", f"/issues?state=all&labels={LABEL}&per_page=100&page={page}", missing=True)
        if batch is None:
            return []
        if not isinstance(batch, list) or len(batch) > 100:
            raise SystemExit("notify_issue_page")
        found.extend(item for item in batch if isinstance(item, dict) and "pull_request" not in item)
        if len(batch) < 100:
            return found
    raise SystemExit("notify_issue_page_bound")


def tracked(issues, workflow_file):
    token = marker(workflow_file)
    matches = [issue for issue in issues if token in (issue.get("body") or "")]
    matches.sort(key=lambda issue: issue["number"])
    for issue in matches:
        if type(issue.get("number")) is not int or issue["number"] <= 0:
            raise SystemExit("notify_issue_number")
    return matches


def note(text):
    summary_line(text, echo=True)


def assigned(issue):
    people = issue.get("assignees") or []
    return any(isinstance(person, dict) and person.get("login") == ASSIGNEE for person in people)


def comment_has(api, number, url):
    comments = api.call("GET", f"/issues/{number}/comments?per_page=100")
    if not isinstance(comments, list):
        raise SystemExit("notify_issue_comments")
    return any(isinstance(item, dict) and url in (item.get("body") or "") for item in comments)


def record_failure(api, issue, context):
    number = issue["number"]
    if issue.get("state") != "open" or not assigned(issue):
        api.call("PATCH", f"/issues/{number}", {"state": "open", "assignees": [ASSIGNEE]})
    url = context["url"]
    if url not in (issue.get("body") or "") and not comment_has(api, number, url):
        api.call("POST", f"/issues/{number}/comments", {
            "body": f"Failed again: {url} (`{context['sha']}`, {context['event']})."})
    note(f"Updated issue #{number}")


def record_success(api, issue, context):
    if issue.get("state") != "open":
        return
    number = issue["number"]
    api.call("POST", f"/issues/{number}/comments", {
        "body": f"Recovered: {context['url']} (`{context['sha']}`, {context['event']})."})
    api.call("PATCH", f"/issues/{number}", {"state": "closed", "state_reason": "completed"})
    note(f"Closed issue #{number}")


def close_duplicate(api, issue, canonical):
    if issue.get("state") != "open":
        return
    number = issue["number"]
    api.call("POST", f"/issues/{number}/comments", {"body": f"Closing duplicate of #{canonical}."})
    api.call("PATCH", f"/issues/{number}", {"state": "closed", "state_reason": "not_planned"})


def create_issue(api, workflow_file, context):
    name = WORKFLOWS[workflow_file]
    body = "\n".join([
        marker(workflow_file), "",
        f"Scheduled workflow **{name}** failed.", "",
        f"- Workflow: `.github/workflows/{workflow_file}`",
        f"- Run: {context['url']}",
        f"- Commit: `{context['sha']}`",
        f"- Event: {context['event']}", "",
        "This issue stays open until a later run of the same workflow succeeds.", ""])
    created = api.call("POST", "/issues", {
        "title": f"Scheduled failure: {name}", "body": body,
        "labels": [LABEL], "assignees": [ASSIGNEE]})
    if not isinstance(created, dict) or type(created.get("number")) is not int:
        raise SystemExit("notify_issue_create")
    note(f"Opened issue #{created['number']}")


def main():
    event = os.environ.get("GITHUB_EVENT_NAME", "")
    if event not in {"schedule", "push", "workflow_dispatch"}:
        note("Notification skipped for this event")
        return 0
    if os.environ.get("GITHUB_REF") != "refs/heads/main":
        note("Notification skipped off main")
        return 0
    workflow_file = os.environ.get("WORKFLOW_FILE", "")
    if workflow_file not in WORKFLOWS:
        raise SystemExit("notify_workflow")
    outcome = conclusion(parse_results(os.environ.get("JOB_RESULTS", "")))
    note(workflow_file + ": " + outcome)
    if outcome == "ignored":
        return 0
    context = run_context()
    api = GitHub(os.environ.get("GH_TOKEN", ""))
    if outcome == "failure":
        ensure_label(api)
    matches = tracked(listed_issues(api), workflow_file)
    if outcome == "failure" and not matches:
        create_issue(api, workflow_file, context)
        return 0
    if outcome == "failure":
        record_failure(api, matches[0], context)
        for extra in matches[1:]:
            close_duplicate(api, extra, matches[0]["number"])
        return 0
    for issue in matches:
        record_success(api, issue, context)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
