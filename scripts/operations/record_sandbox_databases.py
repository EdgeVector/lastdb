"""Exercise `app prepare` and `share contact` from inside a sandboxed app via `/v1/x/databases`."""

import json
import os
from pathlib import Path
import subprocess

from v1_records import contract  # noqa: E402
from record_runs import require

DB_ADMIN_APP = "dbadminproof"
NO_DBS_APP = "nodbsproof"
TARGET_PREPARE_APP = "targetprepare"
PREP_SCHEMA_NAME = f"{TARGET_PREPARE_APP}/PrepNote"
PREP_SCHEMA = {
    "name": PREP_SCHEMA_NAME,
    "schema_type": "Hash",
    "record_keys": {"primary": {"kind": "hash"}},
    "fields": ["id", "body"],
    "field_types": {"id": "String", "body": "String"},
    "field_descriptions": {"id": "item id", "body": "item body"},
}

DB_ADMIN_SCRIPT = """#!/usr/bin/env python3
import json, os, socket, subprocess, sys
from pathlib import Path

home, cli, contact_out, expected_pubkey = sys.argv[1:5]
sock_path = os.environ["LASTDB_SOCKET_PATH"]
assert not Path(sock_path).resolve().is_relative_to(Path(home).resolve()), f"socket inside home: {sock_path}"
if sys.platform == "darwin":
    try:
        (Path(home) / "identity.key").read_bytes()
        raise SystemExit("sandbox allowed reading identity.key")
    except PermissionError:
        pass
    # contract-raw: deliberate bad request — sandbox must refuse owner.sock
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.connect(str(Path(home) / "owner.sock"))
        raise SystemExit("sandbox allowed connecting to owner.sock")
    except PermissionError:
        pass
    finally:
        s.close()
else:
    (Path(home) / "owner.sock").unlink(missing_ok=True)

for attempt in (1, 2):
    prep = subprocess.run(
        [cli, "--data-dir", home, "--db", "work", "app", "prepare", "targetprepare"],
        capture_output=True, text=True, check=False,
    )
    assert prep.returncode == 0, f"sandbox app prepare #{attempt} failed: {prep.stdout}\\n{prep.stderr}"

contact_env = dict(os.environ)
if sys.platform != "darwin":
    contact_env["LASTDB_DISABLE_APP_SANDBOX"] = "1"
res = subprocess.run(
    [cli, "--data-dir", home, "share", "contact", "--out", contact_out],
    env=contact_env, capture_output=True, text=True, check=False,
)
assert res.returncode == 0, f"sandbox share contact failed: {res.stdout}\\n{res.stderr}"
reply = json.loads(res.stdout)
assert reply.get("contact") == contact_out and reply.get("recipient_public_key") == expected_pubkey, reply
verify = subprocess.run(
    [cli, "--data-dir", home, "share", "verify-contact", "--recipient-key", expected_pubkey, contact_out],
    capture_output=True, text=True, check=False,
)
assert verify.returncode == 0, f"share verify-contact failed: {verify.stdout}\\n{verify.stderr}"
"""

# App under test: proves an ungranted databases call is refused (no harness on its path).
NO_DBS_SCRIPT = """#!/usr/bin/env python3
import http.client, json, os, socket, subprocess, sys
from pathlib import Path

home, cli, denied_out, list_body, reply_out = sys.argv[1:6]
sock_path = os.environ["LASTDB_SOCKET_PATH"]
conn = http.client.HTTPConnection("localhost")
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)
conn.sock = s
conn.request("POST", "/v1/x/databases", list_body, {
    "Content-Type": "application/json",
    "X-LastDB-App": os.environ["LASTDB_APP"],
})
resp = conn.getresponse()
Path(reply_out).write_text(json.dumps({"status": resp.status, "raw": resp.read().decode()}))
conn.close()

if sys.platform != "darwin":
    (Path(home) / "owner.sock").unlink(missing_ok=True)
contact_env = dict(os.environ)
if sys.platform != "darwin":
    contact_env["LASTDB_DISABLE_APP_SANDBOX"] = "1"
c_res = subprocess.run(
    [cli, "--data-dir", home, "share", "contact", "--out", denied_out],
    env=contact_env, capture_output=True, text=True, check=False,
)
assert c_res.returncode != 0, f"ungranted app share contact succeeded: {c_res.stdout}"
assert not Path(denied_out).exists(), "ungranted app wrote contact output"
assert "did not declare the extension databases" in c_res.stderr, c_res.stderr

p_res = subprocess.run(
    [cli, "--data-dir", home, "--db", "work", "app", "prepare", "targetprepare"],
    capture_output=True, text=True, check=False,
)
assert p_res.returncode != 0, f"ungranted app prepare succeeded: {p_res.stdout}"
assert "did not declare the extension databases" in p_res.stderr or (
    sys.platform == "darwin" and "not installed" in p_res.stderr
), p_res.stderr
"""


def _run_app(node, cli, app_id, *args):
    apps_root = (node.root / "app-bind-apps").resolve()
    env = {**os.environ, "LASTDB_APPS_ROOT": str(apps_root), "LASTDB_HOME": str(node.home)}
    owner_link = node.home / "owner.sock"
    owner_link.unlink(missing_ok=True)
    owner_link.symlink_to(node.socket)
    try:
        return subprocess.run(
            [str(cli), "--data-dir", str(node.home), "--db", "work", "app", "run",
             app_id, app_id, str(node.home), str(cli), *args],
            env=env, capture_output=True, text=True, timeout=60, check=False,
        )
    finally:
        owner_link.unlink(missing_ok=True)


def exercise(node, cli, work_id, install_local_app):
    apps_root = (node.root / "app-bind-apps").resolve()
    d_data = install_local_app(apps_root, DB_ADMIN_APP, ["databases"], DB_ADMIN_SCRIPT)
    n_data = install_local_app(apps_root, NO_DBS_APP, [], NO_DBS_SCRIPT)
    t_data = install_local_app(
        apps_root, TARGET_PREPARE_APP, [], "#!/bin/sh\ntrue\n",
        access={"read": "*", "write": "*", "extensions": []}, schemas=[PREP_SCHEMA],
    )
    node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
        "app": DB_ADMIN_APP, "data": str(d_data),
        "access": {"read": [], "write": [], "extensions": ["databases"]},
    })
    node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
        "app": NO_DBS_APP, "data": str(n_data),
        "access": {"read": [], "write": [], "extensions": []},
    })
    node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
        "app": TARGET_PREPARE_APP, "data": str(t_data),
        "access": {"read": "*", "write": "*", "extensions": []},
    })

    owner_contact = node.root / "owner.contact"
    owner_res = subprocess.run(
        [str(cli), "--data-dir", str(node.home), "share", "contact", "--out", str(owner_contact)],
        capture_output=True, text=True, timeout=30, check=False,
    )
    require(owner_res.returncode == 0, f"owner share contact failed: {owner_res.stderr}")
    expected_pubkey = json.loads(owner_res.stdout)["recipient_public_key"]

    sandbox_contact = d_data / "sandbox.contact"
    admin_res = _run_app(node, cli, DB_ADMIN_APP, str(sandbox_contact), expected_pubkey)
    require(admin_res.returncode == 0, f"sandbox db-admin proof failed: {admin_res.stdout}\n{admin_res.stderr}")
    require(sandbox_contact.read_text() == owner_contact.read_text(),
            "sandbox share contact differed from owner share contact")

    work_schemas = {row["name"] for row in node.call(f"/api/databases/{work_id}/schemas")[0]["schemas"]}
    require(PREP_SCHEMA_NAME in work_schemas, f"app prepare schema missing from work: {work_schemas}")
    default_schemas = {row["name"] for row in node.call("/api/schemas")[0]["schemas"]}
    require(PREP_SCHEMA_NAME not in default_schemas, "app prepare leaked schema into default db")

    # The sandboxed app cannot import the contract module: the body is built here and the reply checked here.
    list_body = json.dumps(contract.action_request("databases", "list"))
    reply_out = n_data / "list.reply"
    denied_res = _run_app(node, cli, NO_DBS_APP, str(n_data / "denied.contact"), list_body, str(reply_out))
    require(denied_res.returncode == 0, f"ungranted refusal proof failed: {denied_res.stdout}\n{denied_res.stderr}")
    listed = json.loads(reply_out.read_text())
    refusal = contract.check_exchange("POST", "/v1/x/databases", list_body, listed["status"], listed["raw"])
    require(listed["status"] == 403 and refusal["error"]["code"] == "permission_denied",
            f"ungranted databases list was not refused: {listed}")

    for app_id in (DB_ADMIN_APP, NO_DBS_APP, TARGET_PREPARE_APP):
        node.call("/api/apps/unregister", {"app": app_id})
