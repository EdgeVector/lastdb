"""Exercise a developer's local Org through the shipped CLI in the shared-node job."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from dev.processes import socket_request  # noqa: E402

SCHEMA = "devdemo/Note"


def participant(action, argument=None):
    db = os.environ["LASTDB_DEV_DATABASE_ID"]
    sock = Path(os.environ["LASTDB_SOCKET_PATH"])
    if action == "declare":
        return socket_request(sock, "/v1/x/databases", {
            "action": "declare_schema", "database": db, "app_id": "devdemo",
            "schema": {"name": "Note", "descriptive_name": "Note", "purpose_statement": "Developer note.",
                       "schema_type": "Hash", "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
                       "fields": ["text"], "field_types": {"text": "String"},
                       "field_descriptions": {"text": "Note text."}}})
    item = {"database": db, "schema": SCHEMA, "key": {"hash": "offline-edit"}}
    if action == "read":
        return socket_request(sock, "/v1/read", {"reads": [item]})["results"][0]["records"]
    if action == "write":
        return socket_request(sock, "/v1/write", {"mutations": [{**item, "op": "create",
                                                               "record": {"text": "From the writer"}}]})
    return socket_request(sock, "/v1/x/databases", {"database": db, "action": "write_status",
                                                     "mutation_id": argument})["status"]


def exercise(cli, source, env=None):
    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    def app(role, action, *args):
        result = dev("exec", role, "--", sys.executable, str(Path(__file__).resolve()),
                     "app", action, *args, stdout=subprocess.PIPE)
        return json.loads(result.stdout)

    def wait(description, condition):
        deadline = time.monotonic() + (300 if env else 120)
        while time.monotonic() < deadline:
            try:
                if condition():
                    return
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        raise RuntimeError("timed out waiting for " + description)

    try:
        dev("up", "--preset", "org", "--people-source", source, *(["--env", env] if env else []))
        first = json.loads(dev("status", "--json", stdout=subprocess.PIPE).stdout)
        if env:
            # Each node enrolled its own fresh DEV account and syncs through the ExeMem DEV relay.
            accounts = [node["account"] for node in first["nodes"]]
            if first["relay"]["kind"] != "exemem-dev" or not first["relay"]["url"] or not all(accounts) \
                    or len(set(accounts)) != len(accounts):
                raise RuntimeError(f"nodes are not on separate DEV accounts: {first['relay']} {accounts}")
        app("owner", "declare")
        wait("the writer and reader to receive the schema",
             lambda: app("writer", "read") == [] and app("reader", "read") == [])
        dev("stop", "owner")
        if subprocess.run([cli, "dev", "exec", "owner", "--", "true"]).returncode == 0:
            raise RuntimeError("exec reached an offline owner")
        pending = app("writer", "write")
        if pending["status"] != "pending" or app("reader", "read"):
            raise RuntimeError("an offline proposal was applied before the owner's decision")
        dev("start", "owner")
        wait("publication", lambda: app("writer", "status", pending["mutation_id"]) == "published")
        wait("the reader's record", lambda: bool(app("reader", "read")))
        dev("down")
        dev("up")
        again = json.loads(dev("status", "--json", stdout=subprocess.PIPE).stdout)
        if again["database"] != first["database"] or not app("reader", "read"):
            raise RuntimeError("the session did not resume its org and record")
        directory = Path(again["directory"])
        dev("down", "--delete")
        if directory.exists():
            raise RuntimeError("down --delete left the session directory")
        print("The writer proposed offline. The owner published, the reader received, and the org resumed.")
    finally:
        dev("down", "--delete")


if __name__ == "__main__":
    if sys.argv[1] == "app":
        print(json.dumps(participant(*sys.argv[2:])))
    else:
        exercise(*sys.argv[1:])
