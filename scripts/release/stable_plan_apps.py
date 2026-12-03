"""Resolve which app commits a stable plan freezes and proves."""

from __future__ import annotations

import base64
import json
from pathlib import Path
import re
from urllib.error import HTTPError

from nightly_plan import _capture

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


def api(path, method="GET", payload=None):
    if not path.startswith(("repos/EdgeVector/lastdb/", "repos/" + TAP + "/",
                            *(f"repos/EdgeVector/{app}/" for app in APPS))):
        raise ValueError("Release request outside the fixed repositories")
    cmd = ["gh", "api", "--method", method, path]
    body = b""
    if payload is not None:
        cmd += ["--input", "-"]
        body = json.dumps(payload).encode()
    return json.loads(_capture(cmd, body) or "null")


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
