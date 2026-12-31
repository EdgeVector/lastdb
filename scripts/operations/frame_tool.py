"""The proofs' client of `frame-tool`, the program that signs relay requests.

A proof holds no definition of a request signature. That is in the contract crates, and
`frame-tool` (`contracts/relay_protocol/src/bin/frame_tool/main.rs`) is the program of those crates
that a script calls: this file starts it, sends one JSON request and returns the JSON answer.
The proofs of the deployed relay import this file.

The program is `$LASTDB_FRAME_TOOL`, or `target/debug/frame-tool`, or `target/release/frame-tool`
(`cargo build -p relay_protocol --features frame-tool --bin frame-tool`).
"""
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
TOOL_ENV = "LASTDB_FRAME_TOOL"
BUILD = "cargo build -p relay_protocol --features frame-tool --bin frame-tool"


def _program():
    named = os.environ.get(TOOL_ENV)
    candidates = [Path(named)] if named else []
    candidates += [ROOT / "target" / "debug" / "frame-tool", ROOT / "target" / "release" / "frame-tool"]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise RuntimeError(f"no frame-tool to sign requests with: set {TOOL_ENV} or run `{BUILD}`")


def _ask(request):
    done = subprocess.run([str(_program())], input=json.dumps(request).encode(), capture_output=True,
                          timeout=300, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"frame-tool failed: {done.stderr.decode(errors='replace').strip()}")
    return json.loads(done.stdout)


def sign_request(key, relay_url, database, path, body, issued_at, nonce):
    """The headers of one relay request signed with `key`, as the node signs it. `relay_url` is the base
    URL of the relay (the signature covers its host), `body` the exact text of the request body,
    `issued_at` the time in seconds and `nonce` 32 random bytes in hex."""
    return _ask({"sign_request": {"signing_key": bytes(key).hex(), "relay_url": relay_url, "database_id": database,
                                  "path": path, "body": body, "issued_at_secs": issued_at, "nonce": nonce}})["headers"]


def signer(key):
    """The public key (64 hex) of the Ed25519 seed `key`: the `signer` of a relay request."""
    return _ask({"signer": bytes(key).hex()})["signer"]
