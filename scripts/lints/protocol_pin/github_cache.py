"""Authenticated GitHub HTTP client with ETag/304, bounded retry, and disk cache for protocol_pin."""
from __future__ import annotations

import json
import os
import re
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HEX40_RE = re.compile(r"[0-9a-f]{40}")
MAX_ATTEMPTS = 3
MAX_RATE_LIMIT_WAIT_SECS = 90.0


def gh_tokens() -> list[tuple[str, str]]:
    """Return deduplicated private-repo token candidates, skipping guaranteed-404 tokens."""
    names_to_try: tuple[str, ...] = ("PROTOCOL_PIN_READ_TOKEN", "GH_PAT", "GH_TOKEN")
    if os.environ.get("GITHUB_ACTIONS", "").strip().lower() != "true":
        names_to_try = (*names_to_try, "GITHUB_TOKEN")
    tokens: dict[str, list[str]] = {}
    for name in names_to_try:
        val = os.environ.get(name, "").strip()
        if val:
            tokens.setdefault(val, []).append(name)
    return [("/".join(names), token) for token, names in tokens.items()]


def _rate_limit_wait(exc: urllib.error.HTTPError) -> float | None:
    if exc.code not in (403, 429):
        return None
    retry_after = (exc.headers.get("Retry-After") or "").strip()
    if retry_after.isdigit():
        return float(retry_after)
    is_rate_limit = exc.code == 429 or exc.headers.get("X-RateLimit-Remaining") == "0"
    reset_raw = (exc.headers.get("X-RateLimit-Reset") or "").strip()
    if is_rate_limit and reset_raw.isdigit():
        return max(0.0, float(reset_raw) - time.time()) + 1.0
    return None


def gh_request(
    url: str, token: str, *, if_none_match: str | None = None
) -> tuple[int, bytes, dict[str, str]]:
    """Perform an authenticated GET with bounded retries on 5xx, URLError, and <=90s rate limits."""
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "lastdb-protocol-pin"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if if_none_match:
        headers["If-None-Match"] = if_none_match
    for attempt in range(1, MAX_ATTEMPTS + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, resp.read(), resp_headers
        except urllib.error.HTTPError as exc:
            try:
                exc_headers = {k.lower(): v for k, v in exc.headers.items()}
                if exc.code == 304 and if_none_match:
                    return 304, b"", exc_headers
                wait_s = _rate_limit_wait(exc)
                if wait_s is not None and wait_s <= MAX_RATE_LIMIT_WAIT_SECS and attempt < MAX_ATTEMPTS:
                    time.sleep(max(0.5, wait_s))
                    continue
                if 500 <= exc.code < 600 and attempt < MAX_ATTEMPTS:
                    time.sleep(float(2 ** (attempt - 1)))
                    continue
                raise
            finally:
                exc.close()
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt < MAX_ATTEMPTS:
                time.sleep(float(2 ** (attempt - 1)))
                continue
            raise
    raise RuntimeError("unreachable retry exhaustion")


def _cache_dir() -> Path | None:
    raw = os.environ.get("PROTOCOL_PIN_CACHE_DIR", "").strip()
    return Path(raw) if raw else None


def _atomic_write(target: Path, payload: bytes) -> None:
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(target.parent))
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
            os.replace(tmp_name, target)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    except OSError:
        pass


def read_cached_ref() -> tuple[str, str] | None:
    root = _cache_dir()
    if root is None:
        return None
    try:
        data = json.loads((root / "ref_etag.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    etag, sha = data.get("etag"), data.get("sha")
    if (
        isinstance(etag, str)
        and etag
        and not any(ch in etag for ch in ("\r", "\n"))
        and isinstance(sha, str)
        and HEX40_RE.fullmatch(sha)
    ):
        return etag, sha
    return None


def write_cached_ref(etag: str | None, sha: str) -> None:
    root = _cache_dir()
    if root is None or not etag or any(ch in etag for ch in ("\r", "\n")) or not HEX40_RE.fullmatch(sha):
        return
    _atomic_write(root / "ref_etag.json", json.dumps({"etag": etag, "sha": sha}).encode("utf-8"))


def read_cached_pin(source_sha: str) -> str | None:
    root = _cache_dir()
    if root is None or not HEX40_RE.fullmatch(source_sha):
        return None
    try:
        val = (root / "pins" / f"{source_sha}.txt").read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return val if HEX40_RE.fullmatch(val) else None


def write_cached_pin(source_sha: str, fold_sha: str) -> None:
    root = _cache_dir()
    if root is None or not HEX40_RE.fullmatch(source_sha) or not HEX40_RE.fullmatch(fold_sha):
        return
    _atomic_write(root / "pins" / f"{source_sha}.txt", f"{fold_sha}\n".encode("utf-8"))
