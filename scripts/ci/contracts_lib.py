#!/usr/bin/env python3
"""Shared helpers for LastDB canonical contract CI gates.

Provides fail-closed git base resolution, fail-closed `oasdiff` wrappers that
separate spec/parse errors from breaking-change findings, doc-key stripping for
semantic comparisons, and live GitHub PR/commit label resolution.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

DOC_ONLY_KEYS = frozenset({"description", "title", "summary"})


def ensure_base_commit(base: str) -> bool:
    """Return False when `base` is empty/zero (no comparison requested).

    Raises RuntimeError (fail closed) if a non-empty `base` does not resolve
    to a git commit object in the local checkout.
    """
    if not base or set(base) == {"0"}:
        return False
    probe = subprocess.run(
        ["git", "cat-file", "-e", f"{base}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe.returncode != 0:
        raise RuntimeError(
            f"base commit {base!r} is not present in git history "
            f"(fetch-depth must include the base commit)"
        )
    return True


def git_show_base(base: str, rel_path: str) -> str | None:
    """Return `rel_path` at `base`, or None if the path did not exist there."""
    shown = subprocess.run(
        ["git", "show", f"{base}:{rel_path}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return shown.stdout if shown.returncode == 0 else None


def strip_doc_keys(obj, *, in_properties: bool = False):
    """Return a deep copy of JSON-like `obj` with doc-only metadata keys removed.

    Keys directly inside a JSON Schema `"properties"` mapping are wire field names
    (e.g. a real field named `description` or `title`) and are never stripped.
    """
    if isinstance(obj, dict):
        return {
            key: strip_doc_keys(val, in_properties=(key == "properties"))
            for key, val in obj.items()
            if in_properties or key not in DOC_ONLY_KEYS
        }
    if isinstance(obj, list):
        return [strip_doc_keys(item) for item in obj]
    return obj


def _normalize_changelog_text(raw: str) -> str:
    text = raw.strip()
    if not text or text.lower() in {"no changes detected", "no changes detected."}:
        return ""
    return text


def _is_breaking_item(item: dict) -> bool:
    """True for oasdiff WARN/ERR items (numeric WARN=2/ERR=3, or string), fail-closed."""
    lvl = item.get("level")
    if isinstance(lvl, int) and not isinstance(lvl, bool):
        return lvl >= 2
    if isinstance(lvl, str):
        return lvl.strip().upper() not in {"INFO", "1", "0"}
    return True


def run_oasdiff_breaking(
    oasdiff: str, base_path: Path, head_path: Path
) -> tuple[bool, list[dict], str]:
    """Run `oasdiff breaking` fail-closed.

    Returns `(tool_ok, flagged_items, human_report)`:
    - `tool_ok` is False when `oasdiff` fails to load/parse either OpenAPI
      document or crashes; callers MUST fail closed and NEVER allow
      `--break-approved` to override `tool_ok == False`.
    - `flagged_items` lists findings with level `ERR` (3) or `WARN` (2).
    """
    raw = subprocess.run(
        [oasdiff, "breaking", str(base_path), str(head_path), "--format", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if raw.returncode != 0:
        detail = (raw.stderr or raw.stdout).strip() or f"exit {raw.returncode}"
        return False, [], f"oasdiff breaking failed to analyze spec: {detail}"
    try:
        items = json.loads(raw.stdout or "[]")
    except json.JSONDecodeError as exc:
        return False, [], f"oasdiff breaking returned invalid JSON: {exc}"
    if not isinstance(items, list):
        return False, [], f"oasdiff breaking returned unexpected payload type: {type(items).__name__}"

    flagged = [item for item in items if not isinstance(item, dict) or _is_breaking_item(item)]
    if not flagged:
        return True, [], ""

    pretty = subprocess.run(
        [oasdiff, "breaking", str(base_path), str(head_path), "--format", "text"],
        capture_output=True,
        text=True,
        check=False,
    )
    if pretty.returncode != 0:
        detail = (pretty.stderr or pretty.stdout).strip() or f"exit {pretty.returncode}"
        return False, flagged, f"oasdiff breaking text formatting failed: {detail}"
    report = (pretty.stdout + pretty.stderr).strip()
    return True, flagged, report


def run_oasdiff_changelog(oasdiff: str, base_path: Path, head_path: Path) -> tuple[bool, str]:
    """Run `oasdiff changelog` fail-closed and suppress no-change boilerplate."""
    res = subprocess.run(
        [oasdiff, "changelog", str(base_path), str(head_path), "--format", "text"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        detail = (res.stderr or res.stdout).strip() or f"exit {res.returncode}"
        return False, f"oasdiff changelog failed to analyze spec: {detail}"
    return True, _normalize_changelog_text(res.stdout)


def _gh_api_lines(endpoint: str, jq: str, *, paginate: bool = False) -> list[str] | None:
    cmd = ["gh", "api"]
    if paginate:
        cmd.append("--paginate")
    cmd.extend([endpoint, "--jq", jq])
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=30)
    except (subprocess.TimeoutExpired, OSError) as exc:
        print(
            f"contracts: warning: live label lookup ({endpoint}) failed ({exc}), "
            "using workflow event labels",
            flush=True,
        )
        return None
    if res.returncode != 0:
        print(
            f"contracts: warning: live label lookup ({endpoint}) failed, "
            f"using workflow event labels: {res.stderr.strip()[:200]}",
            flush=True,
        )
        return None
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def _push_commits(base_sha: str, head_sha: str) -> list[str]:
    if base_sha and set(base_sha) != {"0"}:
        res = subprocess.run(
            ["git", "rev-list", "--max-count=20", f"{base_sha}..{head_sha}"],
            capture_output=True,
            text=True,
            check=False,
        )
        commits = [line.strip() for line in res.stdout.splitlines() if line.strip()]
        if res.returncode == 0 and commits:
            return commits
    return [head_sha]


def fetch_live_labels(
    repo: str,
    event_name: str,
    pr_number: str,
    head_sha: str,
    fallback: set[str],
    base_sha: str = "",
) -> set[str]:
    """Resolve PR labels live via `gh api` so re-runs and main pushes stay accurate.

    - On `pull_request`: queries `pulls/{pr_number}` (matches `pull-requests: read`).
    - On `push`: inherits labels from merged PRs into `main` across `base_sha..head_sha`.
    - Falls back to `fallback` when offline, timed out, or without `GH_TOKEN`.
    """
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token or not repo:
        return set(fallback)
    if event_name == "pull_request" and pr_number:
        lines = _gh_api_lines(f"repos/{repo}/pulls/{pr_number}", ".labels[].name")
        return set(fallback) if lines is None else set(lines)
    if event_name == "push" and head_sha:
        labels: set[str] = set()
        jq = '[.[] | select(.merged_at != null and .base.ref == "main")] | .[].labels[].name'
        for sha in _push_commits(base_sha, head_sha):
            lines = _gh_api_lines(f"repos/{repo}/commits/{sha}/pulls", jq, paginate=True)
            if lines is None:
                return set(fallback) | labels
            labels.update(lines)
        return labels
    return set(fallback)
