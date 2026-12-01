"""HTTP helpers for the app-dependencies rank ops proof.

Reads DEV registry endpoints and the pinned list key from
`lastdb_node/environments.json` so source lints stay clean.
"""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import subprocess
import urllib.error
import urllib.request

PROFILE = Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json"
SOURCE = "https://github.com/EdgeVector/lastdb.git"
ACCOUNT = "c31273ae73b0eae74ba336e0559d106d"
PUBLISHER_KEY = "xvVDMFJBvn9FwmVR0VvoCUK+Hsdqk0MrM2mxfbi+A50="


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class DevHTTPError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f"DEV HTTP {code}")


def profile(env: str = "dev"):
    return json.loads(PROFILE.read_text())["environments"][env]


def registry_endpoints(env: str = "dev"):
    data = profile(env)
    api = data["registry_api"].rstrip("/")
    index = data["registry_index"].rstrip("/")
    if not index.endswith("/v1/lists"):
        raise RuntimeError("registry_index does not end in /v1/lists")
    rank = index[: -len("/v1/lists")] + "/v1/rank"
    return api, index, rank, data["registry_list_key"]


def request(url, payload=None, bearer=None, method=None):
    headers = {"Content-Type": "application/json", "User-Agent": "lastdb-app-rank-proof"}
    if bearer is not None:
        headers["Authorization"] = "Bearer " + bearer
    req = urllib.request.Request(
        url,
        data=None if payload is None else json.dumps(payload).encode(),
        headers=headers,
        method=method,
    )
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=45) as response:
            raw = response.read(3 * 1024 * 1024 + 1)
            if len(raw) > 3 * 1024 * 1024:
                raise RuntimeError("DEV response exceeded its bound")
            if not raw:
                return None
            return json.loads(raw)
    except urllib.error.HTTPError as exc:
        raise DevHTTPError(exc.code) from None


def signed_object(base_url, list_key: str):
    http = urllib.request.build_opener(NoRedirect)
    with http.open(base_url, timeout=30) as response:
        data = response.read(2 * 1024 * 1024 + 1)
    envelope = request(base_url + ".sig")
    public = base64.b64decode(list_key)
    digest = hashlib.sha256(data).hexdigest()
    if (
        len(data) > 2 * 1024 * 1024
        or envelope.get("alg") != "ed25519"
        or envelope.get("key_id") != hashlib.sha256(public).hexdigest()
        or envelope.get("payload_sha256") != digest
    ):
        raise RuntimeError("DEV signed envelope differs")
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    Ed25519PublicKey.from_public_bytes(public).verify(
        base64.b64decode(envelope["sig"]), digest.encode()
    )
    return json.loads(data), digest


def write_app(root: Path, app_id: str, dependencies: list[str]) -> Path:
    source = root / app_id
    source.mkdir(mode=0o700)
    manifest = {
        "app_id": app_id,
        "version": "0.0.1",
        "audience": "public",
        "metadata": {
            "display_name": f"Rank proof {app_id}",
            "description": "Synthetic DEV listing used only to prove dependencies and rank.",
        },
        "dependencies": dependencies,
        "access": {"read": [], "write": [], "extensions": []},
        "schemas": [],
    }
    (source / "lastdb-app.json").write_text(json.dumps(manifest, indent=2) + "\n")
    subprocess.run(["git", "init", "-q"], cwd=source, check=True)
    subprocess.run(["git", "remote", "add", "origin", SOURCE], cwd=source, check=True)
    subprocess.run(["git", "add", "lastdb-app.json"], cwd=source, check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.email=rank-proof@example.invalid",
            "-c",
            "user.name=rank-proof",
            "commit",
            "-q",
            "-m",
            f"rank proof {app_id}",
        ],
        cwd=source,
        check=True,
    )
    return source
