#!/usr/bin/env python3
"""Probe the configured DEV mailbox public origin.

Reads `mailbox_origin` from `LASTDB_DEV_ENVIRONMENTS_JSON`,
`LASTDB_DEV_ENVIRONMENTS_FILE`, or `~/.config/lastdb/dev-environments.json`.
Prints BLOCKED and exits 0 when `mailbox_origin` is unconfigured or does not
answer (DNS, TCP, or TLS). Once reachable, requires HTTP 200 or 404 with no
redirects (exiting 1 otherwise). This probe does not upload and does not
start a mailbox client. Setting LASTDB_MAILBOX is unnecessary; `1` is harmless.
"""

from __future__ import annotations

import http.client
import json
import os
import socket
import ssl
import sys
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "lastdb_node" / "environments.json"
PROBE_OBJECT_PATH = "/m/" + ("11" * 32)
TIMEOUT_SECONDS = 10


def blocked(reason: str) -> int:
    print(f"BLOCKED DEV mailbox_origin is unavailable ({reason})")
    return 0


def _unwrap_dev_profile(doc: object) -> dict:
    if isinstance(doc, dict) and "environments" in doc:
        envs = doc["environments"]
        if isinstance(envs, dict) and isinstance(envs.get("dev"), dict):
            return envs["dev"]
    if isinstance(doc, dict):
        return doc
    raise ValueError("DEV endpoints config must be a JSON object")


def _dev_config_path() -> Path | None:
    override = os.environ.get("LASTDB_DEV_ENVIRONMENTS_FILE")
    if override is not None:
        return Path(override).expanduser() if override.strip() else None
    xdg = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = Path(xdg) if xdg else (Path.home() / ".config")
    return base / "lastdb" / "dev-environments.json"


def _load_dev_mailbox_origin() -> str | None:
    raw_env = os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON")
    if raw_env is not None:
        if not raw_env.strip():
            return None
        profile = _unwrap_dev_profile(json.loads(raw_env))
        return str(profile.get("mailbox_origin") or "").strip() or None
    path = _dev_config_path()
    if path is not None and path.is_file():
        profile = _unwrap_dev_profile(json.loads(path.read_text(encoding="utf-8")))
        return str(profile.get("mailbox_origin") or "").strip() or None
    return None


def _prod_mailbox_origin() -> str:
    data = json.loads(PROFILE.read_text(encoding="utf-8"))
    return str(data.get("environments", {}).get("prod", {}).get("mailbox_origin") or "").strip().rstrip("/")


def main() -> int:
    try:
        origin = _load_dev_mailbox_origin()
    except (OSError, ValueError) as err:
        return blocked(type(err).__name__)
    if not origin:
        return blocked("mailbox_origin is not configured")
    parts = urlsplit(origin)
    if parts.scheme != "https" or not parts.hostname or parts.query or parts.fragment:
        print("FAIL DEV mailbox_origin must be an https:// origin", file=sys.stderr)
        return 1
    if origin.rstrip("/").lower() == _prod_mailbox_origin().lower():
        print("FAIL DEV mailbox_origin matches PROD mailbox_origin", file=sys.stderr)
        return 1
    base_path = parts.path.rstrip("/")
    req_path = f"{base_path}{PROBE_OBJECT_PATH}"
    conn = http.client.HTTPSConnection(
        parts.hostname,
        port=parts.port,
        timeout=TIMEOUT_SECONDS,
        context=ssl.create_default_context(),
    )
    try:
        conn.request("GET", req_path)
        resp = conn.getresponse()
        status = resp.status
        location = resp.getheader("Location")
        resp.read(1024)
    except (socket.timeout, TimeoutError, ConnectionError, ssl.SSLError, OSError) as err:
        return blocked(type(err).__name__)
    finally:
        conn.close()
    if 300 <= status < 400 or location is not None:
        print(f"FAIL DEV mailbox returned redirect HTTP {status}", file=sys.stderr)
        return 1
    if status not in (200, 404):
        print(f"FAIL DEV mailbox returned unexpected HTTP {status}", file=sys.stderr)
        return 1
    print(f"ATTACHED DEV mailbox HTTP {status}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
