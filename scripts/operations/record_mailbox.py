"""Generic mailbox permission and app isolation operations on the record-home node.

Runs only inside the existing isolated CI product operation. No cloud requests.
"""

import base64
import json
import time
from pathlib import Path

from harness import send_unix_request
from record_runs import require


def exercise(node):
    apps = ("mailboxproof", "othermailbox", "deniedmailbox")
    for app in apps:
        node.call("/api/apps/register", {
            "app": app, "access": {"read": [], "write": [],
                "extensions": [] if app == apps[2] else ["mailbox"]},
        })
    socket = Path(node.socket).with_name("apps.sock")

    def call(app, body):
        status, raw, *_ = send_unix_request(socket, "POST", "/v1/x/mailbox", body,
            {"Content-Type": "application/json", "X-LastDB-App": app})
        return status, json.loads(raw)

    def granted(body):
        status, reply = call(apps[0], body)
        require(status == 200, "authorized mailbox operation refused")
        return reply

    require(call(apps[2], {"action": "identity"})[0] == 403,
            "mailbox permission was not enforced")
    identity = granted({"action": "identity"})
    require(not any("secret" in key or "private" in key for key in identity),
            "mailbox identity exposed secret material")
    signed = granted({"action": "sign", "purpose": "opaque-proof", "payload": {"message": "synthetic"}})
    verified = granted({"action": "verify", "purpose": "opaque-proof", "statement": signed["statement"]})
    require(verified["signer"] == identity["node_key"] and verified["payload"] == {"message": "synthetic"},
            "mailbox signature did not preserve opaque data")
    require(call(apps[1], {"action": "verify", "purpose": "opaque-proof", "statement": signed["statement"]})[0] == 400,
            "another app accepted a statement outside its namespace")
    plain = base64.b64encode(b"synthetic opaque mailbox bytes").decode()
    sealed = granted({"action": "seal", "header": {"version": 1, "kind": "mailbox",
        "address": "12" * 32, "issued_at_ms": "1"},
        "recipient_key": identity["encryption_key"], "plaintext": plain})
    opened = granted({"action": "open", "object": sealed["object"]})
    require(opened["plaintext"] == plain, "mailbox did not open its own app envelope")
    require(call(apps[1], {"action": "open", "object": sealed["object"]})[0] == 403,
            "another app decrypted this app's mailbox")
    require(call(apps[0], {"action": "upload", "object": sealed["object"],
            "environment": "unknown"})[0] == 400,
            "paid upload ignored an explicit invalid environment")
    require(call(apps[0], {"action": "register_voucher", "voucher_hash": "12" * 32,
            "address": "12" * 32, "ends_at_ms": int(time.time() * 1000) + 60_000,
            "environment": "unknown"})[0] == 400,
            "voucher registration ignored an explicit invalid environment")
    marker = node.home / "mailbox-disabled"
    marker.write_bytes(b"")
    try:
        require(call(apps[0], {"action": "identity"})[0] == 403,
                "mailbox ignored this home's explicit off setting")
    finally:
        marker.unlink()
    granted({"action": "identity"})
    for name in ("mailbox-invites", "mailbox-requests", "mailbox-joins"):
        directory = node.home / name
        require(not directory.exists(), "native startup created retired invitation state")
        directory.mkdir(mode=0o700)
        (directory / "retained").write_bytes(b"retained legacy state")
    print("Mailbox: app permission, scoped signatures, cross-app isolation and explicit paid target refusals passed", flush=True)


def check_legacy_retained(node):
    for name in ("mailbox-invites", "mailbox-requests", "mailbox-joins"):
        require((node.home / name / "retained").read_bytes() == b"retained legacy state",
                "native restart changed retired invitation state")
    print("Mailbox: native startup creates no invitation state and preserves existing directories across restart", flush=True)
