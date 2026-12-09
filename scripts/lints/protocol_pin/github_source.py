"""GitHub LastDB Cloud pin resolution and fork-PR base-tree/usage guard for cloud_backup_protocol."""
from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
from pathlib import Path

from protocol_pin.github_cache import (
    HEX40_RE,
    gh_request,
    gh_tokens,
    read_cached_pin,
    read_cached_ref,
    read_cached_services,
    write_cached_pin,
    write_cached_ref,
    write_cached_services,
)
from protocol_pin.wire import norm_code

DEPLOYED_SOURCE_REF = "prod-relay-source"
DEPLOYED_REF_API = f"https://api.github.com/repos/EdgeVector/lastdb-infra/git/ref/heads/{DEPLOYED_SOURCE_REF}"  # public-boundary-ok: internal protocol pin check against deployed storage revision
INFRA_API = "https://api.github.com/repos/EdgeVector/lastdb-infra"  # public-boundary-ok: internal protocol pin check against deployed storage revision
# Rust service sources sit under one `<name>_service/` directory of that repository.
# The directory name is not pinned here, so a rename there does not break this read.
SERVICE_DIR = re.compile(r"/[a-z_]+_service/")
FORK_MAINTAINER_HINT = (
    "Changes to cloud_backup_protocol/ or new client wire usage from a fork or "
    "Dependabot PR require a maintainer to run CI on an in-repo branch against prod-relay-source."
)
TOKEN_HINT = (
    "PROTOCOL_PIN_READ_TOKEN or GH_PAT must have contents-read access to this private repository. "
    "This check fails closed until the deployed source revision can be read."
)


def git_run(repo: Path, *args: str, text: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=text)


def is_untrusted_fork_pr() -> bool:
    """Return True only for external fork or Dependabot pull_request runs without private-repo tokens."""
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


def _verify_fork_client_usage(repo: Path, base_sha: str) -> None:
    from protocol_pin.ast_scan import collect_usage, load_protocol

    head_schema = load_protocol(repo)
    head_usage = collect_usage(repo, head_schema)
    with tempfile.TemporaryDirectory(prefix="protocol-pin-base-") as tmp:
        arc = git_run(repo, "archive", base_sha, text=False)
        if arc.returncode != 0:
            raise SystemExit(
                f"cloud-protocol-pin: external fork PR could not archive base commit {base_sha} "
                f"to compare client wire usage. {FORK_MAINTAINER_HINT}"
            )
        subprocess.run(["tar", "-x", "-C", tmp], input=arc.stdout, check=True)
        base_root = Path(tmp)
        base_schema = load_protocol(base_root)
        base_usage = collect_usage(base_root, base_schema)

    added: list[str] = []
    for label, diff in (
        ("request_roots", sorted(head_usage.request_roots - base_usage.request_roots)),
        ("response_roots", sorted(head_usage.response_roots - base_usage.response_roots)),
        (
            "sent_variants",
            sorted(f"{p}::{v}" for p, v in (head_usage.sent_variants - base_usage.sent_variants)),
        ),
        (
            "sent_fields",
            sorted(
                f"{p}{'::' + v if v else ''}.{f}"
                for p, v, f in (head_usage.sent_fields - base_usage.sent_fields)
            ),
        ),
    ):
        if diff:
            added.append(f"{label}={diff}")
    if added:
        raise SystemExit(
            f"cloud-protocol-pin: external fork PR introduces new cloud_backup_protocol client "
            f"usage beyond base {base_sha} ({'; '.join(added)}), and PROTOCOL_PIN_READ_TOKEN / "
            f"GH_PAT are unavailable on untrusted pull requests. {FORK_MAINTAINER_HINT}"
        )


def verify_untrusted_fork_pr(repo: Path) -> bool:
    """Allow secretless fork/Dependabot PRs only when protocol tree and client usage match base."""
    if not is_untrusted_fork_pr():
        return False

    base_sha = os.environ.get("BASE_SHA", "").strip().lower()
    if not HEX40_RE.fullmatch(base_sha) or set(base_sha) == {"0"}:
        raise SystemExit(
            "cloud-protocol-pin: external fork PR has missing or invalid BASE_SHA; "
            f"cannot verify that cloud_backup_protocol is unchanged. {FORK_MAINTAINER_HINT}"
        )

    clean = git_run(repo, "status", "--porcelain", "--", "cloud_backup_protocol")
    if clean.returncode != 0 or clean.stdout.strip():
        raise SystemExit(
            "cloud-protocol-pin: external fork PR has an unclean or unverifiable "
            f"working tree under cloud_backup_protocol/. {FORK_MAINTAINER_HINT}"
        )

    if git_run(repo, "cat-file", "-e", f"{base_sha}^{{commit}}").returncode != 0:
        fetch = git_run(repo, "fetch", "--no-tags", "--depth=1", "origin", base_sha)
        if fetch.returncode != 0 or git_run(repo, "cat-file", "-e", f"{base_sha}^{{commit}}").returncode != 0:
            raise SystemExit(
                f"cloud-protocol-pin: external fork PR could not fetch base commit {base_sha} "
                f"to verify cloud_backup_protocol is unchanged. {FORK_MAINTAINER_HINT}"
            )

    head_tree = _resolve_protocol_tree(repo, "HEAD")
    base_tree = _resolve_protocol_tree(repo, base_sha)
    if head_tree is None or base_tree is None:
        raise SystemExit(
            f"cloud-protocol-pin: external fork PR could not resolve cloud_backup_protocol "
            f"tree OIDs for HEAD and base {base_sha}. {FORK_MAINTAINER_HINT}"
        )

    if head_tree != base_tree:
        raise SystemExit(
            f"cloud-protocol-pin: external fork PR modifies cloud_backup_protocol "
            f"(HEAD tree {head_tree} != base {base_sha} tree {base_tree}), and "
            "PROTOCOL_PIN_READ_TOKEN / GH_PAT are unavailable on fork pull requests. "
            f"{FORK_MAINTAINER_HINT}"
        )

    _verify_fork_client_usage(repo, base_sha)
    print(
        f"cloud-protocol-pin: external fork PR leaves cloud_backup_protocol and client "
        f"wire usage unchanged from base {base_sha}; skipping private prod-relay-source lookup."
    )
    return True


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


def _require_tokens(resource: str) -> list[tuple[str, str]]:
    tokens = gh_tokens()
    if not tokens:
        _credential_status(resource, "environment", "no private-repo token configured")
        raise SystemExit(f"Could not read {resource}: no private-repo read token is set. {TOKEN_HINT}")
    return tokens


def remote_service_sources(source_sha: str) -> list[str]:
    tokens = _require_tokens("storage service source")
    cached = read_cached_services(source_sha, tokens)
    if cached is not None:
        _credential_status("storage service source", "cache", f"hit at {DEPLOYED_SOURCE_REF}@{source_sha}")
        return cached

    tarball_api = f"{INFRA_API}/tarball/{source_sha}"
    attempts: list[str] = []
    for name, token in tokens:
        try:
            _status, body, _headers = gh_request(tarball_api, token)
            with tarfile.open(fileobj=io.BytesIO(body), mode="r:gz") as tar:
                sources = [
                    norm_code(f.read().decode("utf-8"))
                    for m in tar.getmembers()
                    if m.isfile() and SERVICE_DIR.search(m.name) and m.name.endswith(".rs") and (f := tar.extractfile(m)) is not None
                ]
            if sources:
                write_cached_services(source_sha, token, sources)
                _credential_status("storage service source", name, "read succeeded")
                return sources
            attempts.append(_credential_status("storage service source", name, "no Rust service sources in response"))
        except urllib.error.HTTPError as exc:
            attempts.append(_credential_status("storage service source", name, _http_status(exc)))
        except (OSError, tarfile.TarError, UnicodeDecodeError, ValueError):
            attempts.append(_credential_status("storage service source", name, "request or archive could not be read"))
    raise SystemExit(
        f"Could not read LastDB Cloud storage service sources at {DEPLOYED_SOURCE_REF}@{source_sha}. "
        f"Credential attempts: {'; '.join(attempts)}. {TOKEN_HINT}"
    )


def deployed_source_sha() -> str:
    tokens = _require_tokens("deployed source ref")
    cached = read_cached_ref()
    cached_etag, cached_sha = cached if cached is not None else (None, None)
    attempts: list[str] = []
    for name, token in tokens:
        try:
            status, body, headers = gh_request(DEPLOYED_REF_API, token, if_none_match=cached_etag)
            if status == 304 and cached_sha is not None:
                _credential_status("deployed source ref", name, f"not modified (304) at {cached_sha}")
                return cached_sha
            payload = json.loads(body.decode("utf-8"))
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
            write_cached_ref(headers.get("etag"), sha)
            _credential_status("deployed source ref", name, f"read succeeded at {sha}")
            return sha
        attempts.append(_credential_status("deployed source ref", name, "response was not the expected branch commit"))
    raise SystemExit(
        f"Could not resolve EdgeVector/lastdb-infra {DEPLOYED_SOURCE_REF}. Credential attempts: {'; '.join(attempts)}. "
        f"{TOKEN_HINT}"
    )


def pin_sha(source_sha: str) -> str:
    cached = read_cached_pin(source_sha)
    if cached is not None:
        _credential_status("deployed fold gitlink", "cache", f"hit at {DEPLOYED_SOURCE_REF}@{source_sha} ({cached})")
        return cached
    tokens = _require_tokens("deployed fold gitlink")
    pin_api = f"{INFRA_API}/contents/fold?ref={source_sha}"
    attempts: list[str] = []
    for name, token in tokens:
        try:
            _status, body, _headers = gh_request(pin_api, token)
            payload = json.loads(body.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            attempts.append(_credential_status("deployed fold gitlink", name, _http_status(exc)))
            continue
        except (OSError, UnicodeDecodeError, ValueError):
            attempts.append(_credential_status("deployed fold gitlink", name, "request or JSON response could not be read"))
            continue
        sha = payload.get("sha") if isinstance(payload, dict) else None
        if isinstance(sha, str) and payload.get("type") == "submodule" and HEX40_RE.fullmatch(sha):
            write_cached_pin(source_sha, sha)
            _credential_status("deployed fold gitlink", name, f"read succeeded at {DEPLOYED_SOURCE_REF}@{source_sha} ({sha})")
            return sha
        attempts.append(_credential_status("deployed fold gitlink", name, "response was not a submodule with a valid commit SHA"))
    raise SystemExit(
        f"Could not read EdgeVector/lastdb-infra {DEPLOYED_SOURCE_REF}@{source_sha}'s fold gitlink. "
        f"Credential attempts: {'; '.join(attempts)}. {TOKEN_HINT}"
    )
