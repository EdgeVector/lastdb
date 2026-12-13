"""Generic mailbox app operations shared by record-home and contract conformance.

Used only by existing isolated CI product operations. No cloud requests.
"""

import base64
import json
import time
from pathlib import Path

from v1_records import contract  # noqa: E402
from harness import send_unix_request
from record_runs import require


def exercise_api(call, apps, previous=None):
    """Use only the app socket; a later round opens the earlier round's actual bytes.

    call(app, body, unchecked=False) sends one mailbox request; unchecked=True sends a body
    that breaks the contract on purpose, which the node must refuse.
    """
    def granted(body):
        status, reply = call(apps[0], body)
        require(status == 200, "authorized mailbox operation refused")
        return reply

    require(call(apps[2], {"action": "identity"})[0] == 403,
            "mailbox permission was not enforced")
    identity = granted({"action": "identity"})
    require(not any("secret" in key or "private" in key for key in identity),
            "mailbox identity exposed secret material")
    plain = base64.b64encode(b"synthetic opaque mailbox bytes").decode()
    if previous is None:
        statement = granted({"action": "sign", "purpose": "opaque-proof",
            "payload": {"message": "synthetic"}})["statement"]
        object_bytes = granted({"action": "seal", "header": {"version": 1, "kind": "mailbox",
            "address": "12" * 32, "issued_at_ms": "1"},
            "recipient_key": identity["encryption_key"], "plaintext": plain})["object"]
    else:
        require(all(identity[key] == previous["identity"][key]
                    for key in ("node_key", "encryption_key", "device_id")),
                "mailbox public identity changed after restart")
        statement, object_bytes = previous["statement"], previous["object"]
    verified = granted({"action": "verify", "purpose": "opaque-proof", "statement": statement})
    require(verified["signer"] == identity["node_key"] and verified["payload"] == {"message": "synthetic"},
            "mailbox signature did not preserve opaque data")
    require(call(apps[0], {"action": "verify", "purpose": "another-purpose", "statement": statement})[0] == 400,
            "a statement verified for a different purpose")
    require(call(apps[1], {"action": "verify", "purpose": "opaque-proof", "statement": statement})[0] == 400,
            "another app accepted a statement outside its namespace")
    opened = granted({"action": "open", "object": object_bytes})
    require(opened["plaintext"] == plain, "mailbox did not open its own app envelope")
    require(call(apps[1], {"action": "open", "object": object_bytes})[0] == 403,
            "another app decrypted this app's mailbox")
    require(call(apps[0], {"action": "upload", "object": object_bytes,
            "environment": "unknown"}, unchecked=True)[0] == 400,
            "paid upload ignored an explicit invalid environment")
    require(call(apps[0], {"action": "register_voucher", "voucher_hash": "12" * 32,
            "address": "12" * 32, "ends_at_ms": int(time.time() * 1000) + 60_000,
            "environment": "unknown"}, unchecked=True)[0] == 400,
            "voucher registration ignored an explicit invalid environment")
    return {"identity": identity, "statement": statement, "object": object_bytes}


def exercise(node):
    apps = ("mailboxproof", "othermailbox", "deniedmailbox")
    for app in apps:
        node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": app, "access": {"read": [], "write": [],
                "extensions": [] if app == apps[2] else ["mailbox"]},
        })
    socket = Path(node.socket).with_name("apps.sock")

    def call(app, body, unchecked=False):
        status, raw, *_ = send_unix_request(socket, "POST", "/app/x/mailbox", body,
            {"Content-Type": "application/json", "X-LastDB-App": app}, unchecked=unchecked)
        return status, json.loads(raw)

    exercise_api(call, apps)
    marker = node.home / "mailbox-disabled"
    marker.write_bytes(b"")
    try:
        require(call(apps[0], {"action": "identity"})[0] == 403,
                "mailbox ignored this home's explicit off setting")
    finally:
        marker.unlink()
    require(call(apps[0], {"action": "identity"})[0] == 200,
            "mailbox did not re-enable after removing its opt-out")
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
