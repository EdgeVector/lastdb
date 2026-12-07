"""GitHub LastDB Cloud pin resolution and fork-PR base-tree guard for cloud_backup_protocol."""
from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

from protocol_pin.wire import norm_code

DEPLOYED_SOURCE_REF = "prod-relay-source"
DEPLOYED_REF_API = f"https://api.github.com/repos/EdgeVector/lastdb-infra/git/ref/heads/{DEPLOYED_SOURCE_REF}"
INFRA_API = "https://api.github.com/repos/EdgeVector/lastdb-infra"
# Rust service sources sit under one `<name>_service/` directory of that repository.
# The directory name is not pinned here, so a rename there does not break this read.
SERVICE_DIR = re.compile(r"/[a-z_]+_service/")
HEX40_RE = re.compile(r"[0-9a-f]{40}")
FORK_MAINTAINER_HINT = (
    "Changes to cloud_backup_protocol/ from a fork PR require a maintainer "
    "to run CI on an in-repo branch against prod-relay-source."
)


def git_run(repo: Path, *args: str, text: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=text)


def is_untrusted_fork_pr() -> bool:
    """Return True only for external fork pull_request runs without private-repo tokens."""
    event_name = os.environ.get("GITHUB_EVENT_NAME", "").strip()
    is_fork_pr = os.environ.get("IS_FORK_PR", "").strip().lower()
    pin_token = os.environ.get("PROTOCOL_PIN_READ_TOKEN", "").strip()
    gh_pat = os.environ.get("GH_PAT", "").strip()
    return (
        event_name == "pull_request"
        and is_fork_pr == "true"
        and not pin_token
        and not gh_pat
    )


def _resolve_protocol_tree(repo: Path, rev: str) -> str | None:
    proc = git_run(repo, "rev-parse", "--verify", f"{rev}:cloud_backup_protocol")
    if proc.returncode != 0:
        return None
    oid = proc.stdout.strip()
    if not HEX40_RE.fullmatch(oid):
        return None
    kind = git_run(repo, "cat-file", "-t", oid)
    if kind.returncode != 0 or kind.stdout.strip() != "tree":
        return None
    return oid


def verify_untrusted_fork_pr(repo: Path) -> bool:
    """Allow secretless fork PRs only when cloud_backup_protocol matches base.

    Returns False when full prod-relay-source verification must run (whenever
    PROTOCOL_PIN_READ_TOKEN or GH_PAT is set, or on non-fork / non-PR runs).
    """
    if not is_untrusted_fork_pr():
        return False

    base_sha = os.environ.get("BASE_SHA", "").strip().lower()
    if not HEX40_RE.fullmatch(base_sha) or set(base_sha) == {"0"}:
        raise SystemExit(
            "cloud-protocol-pin: external fork PR has missing or invalid BASE_SHA; "
            "cannot verify that cloud_backup_protocol is unchanged. "
            f"{FORK_MAINTAINER_HINT}"
        )

    clean = git_run(repo, "status", "--porcelain", "--", "cloud_backup_protocol")
    if clean.returncode != 0 or clean.stdout.strip():
        raise SystemExit(
            "cloud-protocol-pin: external fork PR has an unclean or unverifiable "
            "working tree under cloud_backup_protocol/. "
            f"{FORK_MAINTAINER_HINT}"
        )

    if git_run(repo, "cat-file", "-e", f"{base_sha}^{{commit}}").returncode != 0:
        fetch = git_run(repo, "fetch", "--no-tags", "--depth=1", "origin", base_sha)
        if fetch.returncode != 0 or git_run(repo, "cat-file", "-e", f"{base_sha}^{{commit}}").returncode != 0:
            raise SystemExit(
                f"cloud-protocol-pin: external fork PR could not fetch base commit {base_sha} "
                "to verify cloud_backup_protocol is unchanged. "
                f"{FORK_MAINTAINER_HINT}"
            )

    head_tree = _resolve_protocol_tree(repo, "HEAD")
    base_tree = _resolve_protocol_tree(repo, base_sha)
    if head_tree is None or base_tree is None:
        raise SystemExit(
            f"cloud-protocol-pin: external fork PR could not resolve cloud_backup_protocol "
            f"tree OIDs for HEAD and base {base_sha}. "
            f"{FORK_MAINTAINER_HINT}"
        )

    if head_tree == base_tree:
        print(
            f"cloud-protocol-pin: external fork PR leaves cloud_backup_protocol "
            f"unchanged from base {base_sha}; skipping private prod-relay-source lookup."
        )
        return True

    raise SystemExit(
        f"cloud-protocol-pin: external fork PR modifies cloud_backup_protocol "
        f"(HEAD tree {head_tree} != base {base_sha} tree {base_tree}), and "
        "PROTOCOL_PIN_READ_TOKEN / GH_PAT are unavailable on fork pull requests. "
        f"{FORK_MAINTAINER_HINT}"
    )


def _gh_tokens() -> list[tuple[str, str]]:
    tokens: dict[str, list[str]] = {}
    for name in ("GITHUB_TOKEN", "GH_TOKEN", "PROTOCOL_PIN_READ_TOKEN", "GH_PAT"):
        val = os.environ.get(name, "").strip()
        if val:
            tokens.setdefault(val, []).append(name)
    return [("/".join(names), token) for token, names in tokens.items()] + [("anonymous", "")]


def _gh_open(url: str, token: str):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "lastdb-protocol-pin"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30)


def _credential_status(resource: str, name: str, status: str) -> str:
    # Only fixed resource/credential names and status codes reach logs. Never
    # include a token, request headers, response body or transport error text.
    message = f"{resource} via {name}: {status}"
    print(f"cloud-protocol-pin: {message}", file=sys.stderr)
    return message


def _http_status(error: urllib.error.HTTPError) -> str:
    status = f"HTTP {error.code}"
    if error.headers.get("X-RateLimit-Remaining") == "0":
        return f"{status} (GitHub API rate limit exhausted)"
    if error.headers.get("X-GitHub-SSO"):
        return f"{status} (organization SSO authorization required)"
    return status


def remote_service_sources(source_sha: str) -> list[str]:
    tarball_api = f"{INFRA_API}/tarball/{source_sha}"
    attempts: list[str] = []
    for name, token in _gh_tokens():
        try:
            with _gh_open(tarball_api, token) as resp, tarfile.open(fileobj=io.BytesIO(resp.read()), mode="r:gz") as tar:
                sources = [
                    norm_code(f.read().decode("utf-8"))
                    for m in tar.getmembers()
                    if m.isfile() and SERVICE_DIR.search(m.name) and m.name.endswith(".rs") and (f := tar.extractfile(m)) is not None
                ]
            if sources:
                _credential_status("storage service source", name, "read succeeded")
                return sources
            attempts.append(_credential_status("storage service source", name, "no Rust service sources in response"))
        except urllib.error.HTTPError as exc:
            attempts.append(_credential_status("storage service source", name, _http_status(exc)))
        except (OSError, tarfile.TarError, UnicodeDecodeError, ValueError):
            attempts.append(_credential_status("storage service source", name, "request or archive could not be read"))
    raise SystemExit(
        f"Could not read LastDB Cloud storage service sources at {DEPLOYED_SOURCE_REF}@{source_sha}. "
        f"Credential attempts: {'; '.join(attempts)}. "
        "PROTOCOL_PIN_READ_TOKEN or GH_PAT must have contents-read access to this private repository. "
        "This check fails closed until the deployed source revision can be read."
    )


def deployed_source_sha() -> str:
    attempts: list[str] = []
    for name, token in _gh_tokens():
        try:
            with _gh_open(DEPLOYED_REF_API, token) as resp:
                payload = json.load(resp)
        except urllib.error.HTTPError as exc:
            attempts.append(_credential_status("deployed source ref", name, _http_status(exc)))
            continue
        except (OSError, UnicodeDecodeError, ValueError):
            attempts.append(_credential_status("deployed source ref", name, "request or JSON response could not be read"))
            continue
        obj = payload.get("object", {}) if isinstance(payload, dict) else {}
        sha = obj.get("sha") if isinstance(obj, dict) else None
        if (
            isinstance(payload, dict)
            and payload.get("ref") == f"refs/heads/{DEPLOYED_SOURCE_REF}"
            and isinstance(obj, dict)
            and obj.get("type") == "commit"
            and isinstance(sha, str)
            and HEX40_RE.fullmatch(sha)
        ):
            _credential_status("deployed source ref", name, f"read succeeded at {sha}")
            return sha
        attempts.append(_credential_status("deployed source ref", name, "response was not the expected branch commit"))
    raise SystemExit(
        f"Could not resolve EdgeVector/lastdb-infra {DEPLOYED_SOURCE_REF}. Credential attempts: {'; '.join(attempts)}. "
        "PROTOCOL_PIN_READ_TOKEN or GH_PAT must have contents-read access to this private repository. "
        "This check fails closed until a verified PROD source ref can be read."
    )


def pin_sha(source_sha: str) -> str:
    pin_api = f"{INFRA_API}/contents/fold?ref={source_sha}"
    attempts: list[str] = []
    for name, token in _gh_tokens():
        try:
            with _gh_open(pin_api, token) as resp:
                payload = json.load(resp)
        except urllib.error.HTTPError as exc:
            attempts.append(_credential_status("deployed fold gitlink", name, _http_status(exc)))
            continue
        except (OSError, UnicodeDecodeError, ValueError):
            attempts.append(_credential_status("deployed fold gitlink", name, "request or JSON response could not be read"))
            continue
        sha = payload.get("sha") if isinstance(payload, dict) else None
        if isinstance(sha, str) and payload.get("type") == "submodule" and HEX40_RE.fullmatch(sha):
            _credential_status("deployed fold gitlink", name, f"read succeeded at {DEPLOYED_SOURCE_REF}@{source_sha} ({sha})")
            return sha
        attempts.append(_credential_status("deployed fold gitlink", name, "response was not a submodule with a valid commit SHA"))
    raise SystemExit(
        f"Could not read EdgeVector/lastdb-infra {DEPLOYED_SOURCE_REF}@{source_sha}'s fold gitlink. "
        f"Credential attempts: {'; '.join(attempts)}. "
        "PROTOCOL_PIN_READ_TOKEN or GH_PAT must have contents-read access to this private repository. "
        "This check fails closed until the deployed source revision can be read."
    )
