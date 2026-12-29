#!/usr/bin/env python3
"""Open or update a PR bumping swift/VERSION + Package.swift when Swift SDK inputs changed."""
from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys

BRANCH = "cascade/swift-sdk-bump"
REPO = "EdgeVector/lastdb"
WATCH_PATHS = (
    "lastdb_node",
    "lastdb_ffi",
    "swift",
    "fold_db/crates",
    "vendor/laststore",
    "os_compat",
    "schema_service/crates",
    "contracts",
    "cloud_log_storage",
    "relay_transfer",
    "shared_record",
    "app_identity_crypto",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".cargo",
)


def run(cmd: list[str], *, env: dict[str, str] | None = None, check: bool = True) -> str:
    res = subprocess.run(cmd, env=env, text=True, capture_output=True, check=False)
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr.strip()}")
    return res.stdout.strip()


def cascade_pat() -> str:
    """Return CASCADE_GIT_TOKEN (secrets.GH_PAT). Fail clearly when missing."""
    token = os.environ.get("CASCADE_GIT_TOKEN", "").strip()
    if not token:
        raise RuntimeError(
            "CASCADE_GIT_TOKEN (secrets.GH_PAT) is required to push the cascade branch "
            "and to create or update its pull request; github.token cannot create PRs here."
        )
    if any(char.isspace() for char in token):
        raise RuntimeError("CASCADE_GIT_TOKEN must not contain whitespace")
    return token


def git_push_env() -> dict[str, str]:
    """Authenticate Git smart HTTP with CASCADE_GIT_TOKEN only (no github.token fallback)."""
    token = cascade_pat()
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_CONFIG")}
    cred = base64.b64encode(f"x-access-token:{token}".encode()).decode()
    env.update({
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
        "GIT_CONFIG_VALUE_0": f"AUTHORIZATION: basic {cred}",
        "GIT_TERMINAL_PROMPT": "0",
    })
    return env


def pr_env() -> dict[str, str]:
    """Child env carrying CASCADE_GIT_TOKEN as GH_TOKEN for PR create/edit/merge.

    Matches scripts/release/stable_tap.py `_tap_pr_env` (TAP_PR_TOKEN → GH_TOKEN):
    a PAT-authored PR triggers pull_request checks without an amend/force-push.
    """
    token = cascade_pat()
    env = {key: value for key, value in os.environ.items() if key != "GITHUB_TOKEN"}
    env["GH_TOKEN"] = token
    return env


def latest_nightly_sha() -> str | None:
    raw = run(["gh", "release", "list", "-R", REPO, "--limit", "25", "--json", "tagName,isDraft"])
    for rel in json.loads(raw):
        if rel.get("isDraft"):
            continue
        m = re.fullmatch(r"nightly-\d{8}-([0-9a-f]{7,40})", rel.get("tagName") or "")
        if m:
            return run(["git", "rev-parse", m.group(1)])
    return None


def latest_swift_tag() -> str | None:
    raw = run(["gh", "release", "list", "-R", REPO, "--limit", "25", "--json", "tagName,isDraft"])
    for rel in json.loads(raw):
        if not rel.get("isDraft") and re.fullmatch(r"swift-v\d+\.\d+\.\d+", rel.get("tagName") or ""):
            return rel["tagName"]
    return None


def bump_patch(version: str) -> str:
    major, minor, patch = (int(x) for x in version.strip().split("."))
    return f"{major}.{minor}.{patch + 1}"


def arm_auto_merge(url: str, env: dict[str, str]) -> None:
    """Arm squash auto-merge; print failures without failing the run after the PR exists."""
    res = subprocess.run(
        ["gh", "pr", "merge", url, "--auto", "--squash"],
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if res.returncode == 0:
        print(f"Armed auto-merge on {url}")
        return
    detail = (res.stderr or res.stdout or "").strip() or "(no output)"
    print(f"gh pr merge --auto failed (exit {res.returncode}): {detail}")


def main() -> int:
    dry_run = os.environ.get("DRY_RUN", "false").lower() == "true"
    target_sha = latest_nightly_sha()
    if not target_sha:
        print("No published nightly release found; skipping.")
        return 0
    swift_tag = latest_swift_tag()
    if swift_tag:
        run(["git", "fetch", "--no-tags", "origin", f"refs/tags/{swift_tag}:refs/tags/{swift_tag}"])
        changed = run(["git", "diff", "--name-only", f"{swift_tag}..{target_sha}", "--", *WATCH_PATHS])
        if not changed:
            print(f"No Swift SDK input changes between {swift_tag} and {target_sha[:12]}; up to date.")
            return 0
        print(f"Changes since {swift_tag} (target {target_sha[:12]}): {len(changed.splitlines())} file(s)")
    current = Path("swift/VERSION").read_text(encoding="utf-8").strip()
    if swift_tag != f"swift-v{current}":
        print(
            f"swift/VERSION ({current}) is not yet published as swift-v{current}; "
            "waiting for scheduled swift-sdk-release.yml to publish it."
        )
        return 0
    next_ver = bump_patch(current)
    print(f"Swift SDK bump: {current} -> {next_ver} (base {target_sha[:12]})")
    if dry_run:
        print("DRY_RUN=true: skipping commit, push, and PR.")
        return 0

    # Require the PAT before mutating so a missing secret fails before a branch push.
    push_env = git_push_env()
    gh_pr = pr_env()

    run(["git", "checkout", "-B", BRANCH, "origin/main"])
    pkg = Path("Package.swift").read_text(encoding="utf-8")
    old_line, new_line = f'let version = "{current}"', f'let version = "{next_ver}"'
    if old_line not in pkg:
        raise RuntimeError(f"Expected {old_line} in Package.swift")
    Path("Package.swift").write_text(pkg.replace(old_line, new_line, 1), encoding="utf-8")
    Path("swift/VERSION").write_text(f"{next_ver}\n", encoding="utf-8")
    run([sys.executable, "scripts/swift/package_check.py"])
    run(["git", "config", "user.name", "EdgeVector Cascade"])
    run(["git", "config", "user.email", "187236420+edgevector-bot@users.noreply.github.com"])
    run(["git", "add", "Package.swift", "swift/VERSION"])
    run(["git", "commit", "-m", f"Release Swift SDK {next_ver}"])
    # Force-with-lease recovers when cascade/swift-sdk-bump already exists with no open PR.
    run(["git", "push", "--force-with-lease", "origin", f"HEAD:refs/heads/{BRANCH}"], env=push_env)

    existing = json.loads(
        run(["gh", "pr", "list", "-R", REPO, "--head", BRANCH, "--state", "open", "--json", "number,url"], env=gh_pr)
    )
    body = (
        f"Automated daily cascade from verified nightly `{target_sha[:12]}`.\n\n"
        f"Bumps `swift/VERSION` and `Package.swift` from `{current}` to `{next_ver}` so merging "
        f"triggers `swift-sdk-release.yml` (`swift-v{next_ver}`)."
    )
    if existing:
        url = existing[0]["url"]
        run(
            ["gh", "pr", "edit", str(existing[0]["number"]), "-R", REPO, "--title", f"Release Swift SDK {next_ver}", "--body", body],
            env=gh_pr,
        )
        print(f"Updated existing PR: {url}")
    else:
        url = run(
            ["gh", "pr", "create", "-R", REPO, "--head", BRANCH, "--base", "main",
             "--title", f"Release Swift SDK {next_ver}", "--body", body],
            env=gh_pr,
        )
        print(f"Created PR: {url}")
    arm_auto_merge(url, gh_pr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
