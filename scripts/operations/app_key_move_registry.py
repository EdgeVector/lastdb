"""The DEV-only account and publisher key of the app key move proof, and its DEV registry calls.

The seed signs the login of one DEV cloud account, the way `lastdb backup connect` signs in, and
`lastdb app publish --key-file -` signs each listing with it. This module reads the app's listings
and withdraws them. It never names a PROD endpoint.
"""
import base64
import hashlib
import json
from pathlib import Path
import time
import urllib.error
import urllib.request
import uuid

from harness import NoRedirect

ENVIRONMENTS = Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def http_json(url, payload=None, bearer=None):
    """One HTTPS request to the DEV cloud. A refusal is reported by its status only: a reply can hold a session."""
    headers = {"Content-Type": "application/json", "User-Agent": "lastdb-app-key-move-proof"}
    if bearer:
        headers["Authorization"] = "Bearer " + bearer
    request = urllib.request.Request(url, data=None if payload is None else json.dumps(payload).encode(), headers=headers)
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=45) as response:
            return response.status, json.loads(response.read(3 * 1024 * 1024))
    except urllib.error.HTTPError as error:
        return error.code, None


class Publisher:
    """The DEV-only account and publisher key of this proof, and its session with the DEV cloud."""

    def __init__(self, seed):
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        endpoints = json.loads(ENVIRONMENTS.read_text())["environments"]["dev"]
        self.registry, self.seed = endpoints["registry_api"].rstrip("/"), seed.strip()
        key = Ed25519PrivateKey.from_private_bytes(base64.b64decode(self.seed, validate=True))
        public = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        self.public = base64.b64encode(public).decode()
        # The signed login of `lastdb backup connect`. One device id: a login ends this device's last session.
        stamp, name = int(time.time()), public.hex()
        device = uuid.UUID(bytes=hashlib.sha256(b"lastdb-app-key-move-proof:" + public).digest()[:16], version=4)
        body = {"public_key": name, "timestamp": stamp, "device_id": str(device),
                "signature": base64.b64encode(key.sign(f"{name}:{stamp}".encode())).decode()}
        status, reply = http_json(endpoints["exemem_api"].rstrip("/") + "/api/auth/cli/register", body)
        require(status == 200 and reply.get("ok") is True and str(reply.get("api_key", "")).startswith("em_"),
                f"the DEV cloud did not sign the proof's account in (HTTP {status})")
        self.bearer = reply["api_key"]

    def listed(self, app):
        """The channels this account lists the app on in DEV: [(channel, app API version)]."""
        status, reply = http_json(f"{self.registry}/v1/apps/{app}", bearer=self.bearer)
        if status == 404:
            return []
        require(status == 200, f"the DEV registry did not show the listings of {app} (HTTP {status})")
        return [(row["channel"], row["api_version"]) for row in reply.get("interfaces", [])
                if row.get("status", "listed") == "listed"]

    def withdraw(self, app):
        """Take the app out of every DEV list this account put it on. Returns what was withdrawn."""
        gone = []
        for channel, api in self.listed(app):
            status, reply = http_json(f"{self.registry}/v1/apps/{app}/withdraw",
                                      {"channel": channel, "api_version": api}, self.bearer)
            require(status == 200 and reply.get("status") == "withdrawn",
                    f"the DEV registry did not withdraw {app} from {channel} (HTTP {status})")
            gone.append(f"{channel} (app API {api})")
        return gone
