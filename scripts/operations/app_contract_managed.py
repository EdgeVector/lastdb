"""Managed extension admission of the existing core-owned local sample."""

import json
from pathlib import Path
import shutil

from app_contract_stdio import APP, exercise as install_sample, run_command
from harness import send_unix_request
from v1_records import contract

UNKNOWN = "contract_unknown_extension"


def exercise(app):
    install_sample(app)
    node = app.node
    apps_root = node.root / "managed-apps"
    current = apps_root / APP / "current"
    installed = current.resolve(strict=True)
    environment = dict(node.environment, LASTDB_APPS_ROOT=str(apps_root))
    source = node.root / "managed-unknown-source"
    if not source.exists():
        shutil.copytree(node.root / "managed-stdio-source", source)
        path = source / "lastdb-app.json"
        manifest = json.loads(path.read_text())
        if UNKNOWN in manifest["access"]["extensions"]:
            raise RuntimeError("the unknown extension is advertised")
        manifest["version"] = "0.0.2"
        manifest["access"]["extensions"].append(UNKNOWN)
        path.write_text(json.dumps(manifest) + "\n")
    refused = run_command(node, environment, "app", "install", "--from-checkout", str(source),
                          "--accept-install", "--json")
    expected = "names app API extensions this node does not have: " + UNKNOWN
    if refused.returncode == 0 or expected not in refused.stderr:
        raise RuntimeError("managed installation did not refuse its unknown extension")
    if current.resolve(strict=True) != installed:
        raise RuntimeError("a refused managed extension changed the installed app")
    bound = node.call("/api/apps/bind", {"app": APP})
    status, raw, *_ = send_unix_request(Path(bound["socket"]), "POST", "/app/x/mailbox",
                                       contract.action_request("mailbox", "identity"),
                                       {"Content-Type": "application/json",
                                        "X-LastDB-Client": "app-contract-managed"}, timeout=30)
    reply = json.loads(raw)
    if status != 200 or reply.get("ok") is not True or not isinstance(reply.get("node_key"), str):
        raise RuntimeError("the managed sample did not receive its declared mailbox permission")
