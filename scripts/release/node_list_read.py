"""Locate, fetch, and verify the signed node release lists. Used by node_list.py."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from node_list_rules import NODE_LIST_KIND, ListError, canonical, check_list

_SCRIPTS_LIB = Path(__file__).resolve().parents[1] / "lib"
if str(_SCRIPTS_LIB) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_LIB))
import lastdb_contract as _contract  # noqa: E402

PROFILE = Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json"
MAX_OBJECT = 1024 * 1024
# The legacy node list tree that released LastDB builds read. Retire after move day.
LEGACY_NODE_TREE = "/v1/node"
ENVELOPE_KEYS = set(_contract.ENVELOPE_KEYS)


def _unwrap_dev_profile(doc):
    if isinstance(doc, dict) and "environments" in doc:
        envs = doc.get("environments")
        if not isinstance(envs, dict) or not isinstance(envs.get("dev"), dict):
            raise ListError("DEV endpoints config has no environments.dev object")
        return envs["dev"]
    if not isinstance(doc, dict):
        raise ListError("DEV endpoints config must be a JSON object")
    return doc


def _dev_config_path():
    override = os.environ.get("LASTDB_DEV_ENVIRONMENTS_FILE")
    if override is not None:
        return Path(override).expanduser() if override.strip() else None
    xdg = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = Path(xdg) if xdg else (Path.home() / ".config")
    return base / "lastdb" / "dev-environments.json"


def _dev_profile():
    raw_env = os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON")
    if raw_env is not None:
        if not raw_env.strip():
            raise ListError("LASTDB_DEV_ENVIRONMENTS_JSON is empty")
        try:
            return _unwrap_dev_profile(json.loads(raw_env))
        except ValueError as error:
            raise ListError("LASTDB_DEV_ENVIRONMENTS_JSON is not valid JSON") from error
    path = _dev_config_path()
    if path is not None and path.is_file():
        try:
            return _unwrap_dev_profile(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError) as error:
            raise ListError(f"failed to read DEV endpoints file {path}") from error
    fallback = json.loads(PROFILE.read_text())["environments"].get("dev")
    if isinstance(fallback, dict):
        return fallback
    raise ListError(
        "DEV endpoints are not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)"
    )


def profile(env):
    if env == "dev":
        return _dev_profile()
    return json.loads(PROFILE.read_text())["environments"][env]


def _current_node_tree():
    return _contract.SIGNED_OBJECTS["nodeList"][0]


def node_index(env):
    """The current signed-list tree (`/node/v2`).

    A runtime DEV config that still names the legacy node tree (`LEGACY_NODE_TREE`) is treated
    as that legacy index: promote it to `/node/v2` so the first write seeds the current tree
    the same way PROD did after the grammar change, while `legacy_node_index` keeps dual-writing
    the legacy tree until move day. Retire the promotion with that tree.
    """
    data = profile(env)
    current = _current_node_tree()
    if data.get("node_index"):
        index = data["node_index"].rstrip("/")
        if index.endswith(LEGACY_NODE_TREE):
            return index[: -len(LEGACY_NODE_TREE)] + current
        if not index.endswith(current):
            raise ListError(f"node_index does not end in {current} or {LEGACY_NODE_TREE}")
        return index
    base = data["registry_index"].rstrip("/")
    source = _contract.SIGNED_OBJECTS["registrySignedReleaseList"][0]
    if not base.endswith(source):
        raise ListError(f"registry_index does not end in {source}, so node_index cannot be derived")
    return base[: -len(source)] + current


def legacy_node_index(env):
    """The legacy tree (`v1/node`) beside the current one in the same bucket. Retire after move day."""
    index = node_index(env)
    current = _current_node_tree()
    if not index.endswith(current):
        raise ListError(f"node_index does not end in {current}")
    return index[: -len(current)] + LEGACY_NODE_TREE


def pinned_keys(env, extra=()):
    texts = list(extra) or profile(env).get("node_release_keys") or []
    if not 1 <= len(texts) <= 2:
        raise ListError(f"environment config has no node_release_keys for {env} (need one or two)")
    keys = []
    for text in texts:
        try:
            raw = base64.b64decode(text, validate=True)
        except ValueError as error:
            raise ListError("A pinned key is not base64") from error
        if len(raw) != 32:
            raise ListError("A pinned key is not 32 bytes")
        keys.append(raw)
    return keys


def object_url(index, channel, target, operation):
    key = _contract.SIGNED_OBJECTS[operation][1].format(channel=channel, target=target)
    return f"{index}/{key}"


# ---------------------------------------------------------------- reading

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def fetch(url, operation, missing_statuses=(403, 404)):
    """HTTPS only, no redirect, at most 1 MiB. Selected HTTP statuses give None."""
    if not url.startswith("https://"):
        raise ListError("A list is read over HTTPS only")
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(urllib.request.Request(url, headers={"User-Agent": "lastdb-node-list"}), timeout=30) as reply:
            if reply.status != _contract.SIGNED_OBJECTS[operation][2]:
                raise ListError(f"{operation} answered unexpected HTTP {reply.status}")
            raw = reply.read(MAX_OBJECT + 1)
    except urllib.error.HTTPError as error:
        if error.code in missing_statuses:
            return None
        raise ListError(f"Reading {url} answered HTTP {error.code}") from error
    except urllib.error.URLError as error:
        raise ListError(f"Reading {url} failed: {error.reason}") from error
    if len(raw) > MAX_OBJECT:
        raise ListError("A list object exceeds 1 MiB")
    return raw


def signed_message(raw, legacy=False):
    """What the signature covers: `node.list ‖ 0x00 ‖ SHA-256(bytes)`, or for the legacy tree the
    hex SHA-256 as ASCII."""
    if legacy:
        return hashlib.sha256(raw).hexdigest().encode("ascii")
    return NODE_LIST_KIND.encode("ascii") + b"\0" + hashlib.sha256(raw).digest()


def verify_pair(raw, sig_raw, keys, channel, target, legacy=False):
    """Verify the exact bytes before they are parsed, then apply every rule. Returns the list."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    try:
        envelope = json.loads(sig_raw)
    except ValueError as error:
        raise ListError("The signature object is not JSON") from error
    if type(envelope) is not dict or set(envelope) != ENVELOPE_KEYS or envelope["alg"] != "ed25519":
        raise ListError("The signature envelope differs from the contract")
    digest = hashlib.sha256(raw).hexdigest()
    if envelope["payload_sha256"] != digest:
        raise ListError("The signature covers other bytes than the list")
    matching = [key for key in keys if hashlib.sha256(key).hexdigest() == envelope["key_id"]]
    if not matching:
        raise ListError("The list is signed by a key that is not pinned")
    try:
        signature = base64.b64decode(envelope["sig"], validate=True)
        if len(signature) != 64:
            raise ValueError
        Ed25519PublicKey.from_public_bytes(matching[0]).verify(signature, signed_message(raw, legacy))
    except (ValueError, InvalidSignature, TypeError) as error:
        raise ListError("The list signature does not verify") from error
    try:
        doc = json.loads(raw)
    except ValueError as error:
        raise ListError("The list is not JSON") from error
    check_list(doc, channel, target, legacy)
    if canonical(doc) != raw:
        raise ListError("The list bytes are not the canonical form")
    return doc


def read_pair(index, channel, target, missing_statuses=(403, 404)):
    def read(operation):
        return fetch(object_url(index, channel, target, operation), operation, missing_statuses)

    return read("nodeList"), read("nodeListSig")


def read_verified(index, channel, target, keys, missing_statuses=(403, 404), legacy=False):
    """The verified list, or None when both objects are missing. One retry after a mismatch."""
    for attempt in (1, 2):
        raw, sig = read_pair(index, channel, target, missing_statuses)
        if raw is None and sig is None:
            return None
        if raw is None or sig is None:
            if attempt == 1:
                time.sleep(2)
                continue
            raise ListError(f"{channel}/{target}: only one of .json and .sig exists")
        try:
            return verify_pair(raw, sig, keys, channel, target, legacy), raw
        except ListError:
            if attempt == 2:
                raise
            time.sleep(2)
    raise ListError("unreachable")
