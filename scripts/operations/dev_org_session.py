"""Exercise a developer's local Org through the shipped CLI.

Usage: dev_org_session.py <lastdb> <people checkout>. The People repository runs it in its CI with its own
checkout on a released LastDB; LastDB's CI checks out no app repository.
"""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from harness import send_unix_request  # noqa: E402

SCHEMA = "devdemo/Note"


def socket_request(path, route, body=None):
    """One contract-checked exchange on a node socket."""
    method = "GET" if body is None else "POST"
    status, raw, _, _, _ = send_unix_request(path, method, route, body, timeout=30)
    if status >= 300:
        raise RuntimeError(f"{route} returned HTTP {status}")
    return json.loads(raw) if raw else {}


def participant(action, argument=None):
    db = os.environ["LASTDB_DEV_DATABASE_ID"]
    sock = Path(os.environ["LASTDB_SOCKET_PATH"])
    if action == "declare":
        return socket_request(sock, "/app/x/databases", {
            "action": "declare_schema", "database": db, "app_id": "devdemo",
            "schema": {"name": "Note", "descriptive_name": "Note", "purpose_statement": "Developer note.",
                       "schema_type": "Hash", "record_keys": {"primary": {"kind": "hash"}},
                       "fields": ["text"], "field_types": {"text": "String"},
                       "field_descriptions": {"text": "Note text."}}})
    item = {"kind": "key", "database": db, "schema": SCHEMA, "key": {"hash": "offline-edit"}}
    if action == "read":
        result = socket_request(sock, "/app/read", {"reads": [item]})["results"][0]
        # A database that is not open yet answers an item error and no records.
        # The caller retries. An empty list is a live database with no row.
        if "records" not in result:
            raise SystemExit(1)
        return result["records"]
    if action == "write":
        mutation = {name: value for name, value in item.items() if name != "kind"}
        return socket_request(sock, "/app/write", {"mutations": [{**mutation, "op": "create",
                                                               "record": {"text": "From the writer"}}]})
    return socket_request(sock, "/app/x/databases", {"database": db, "action": "write_status",
                                                     "mutation_id": argument})["status"]


def exercise(cli, source):
    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    def app(role, action, *args):
        result = dev("exec", role, "--", sys.executable, str(Path(__file__).resolve()),
                     "app", action, *args, stdout=subprocess.PIPE)
        return json.loads(result.stdout)

    def wait(description, condition):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                if condition():
                    return
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        raise RuntimeError("timed out waiting for " + description)

    try:
        dev("up", "--preset", "org", "--people-source", source)
        first = json.loads(dev("status", "--json", stdout=subprocess.PIPE).stdout)
        app("owner", "declare")
        wait("the writer and reader to receive the schema",
             lambda: app("writer", "read") == [] and app("reader", "read") == [])
        dev("stop", "owner")
        if subprocess.run([cli, "dev", "exec", "owner", "--", "true"]).returncode == 0:
            raise RuntimeError("exec reached an offline owner")
        # Org writers hold `write`: they publish directly on their own stream (Tom, 2026-12-03).
        applied = app("writer", "write")
        if applied.get("status") != "applied":
            raise RuntimeError(f"an offline writer write was not applied: {applied!r}")
        wait("the reader's record while the owner is offline", lambda: bool(app("reader", "read")))
        if not app("reader", "read"):
            raise RuntimeError("the reader did not fold the writer's offline direct entry")
        dev("start", "owner")
        wait("the owner's copy of the writer's record", lambda: bool(app("owner", "read")))
        dev("down")
        dev("up")
        again = json.loads(dev("status", "--json", stdout=subprocess.PIPE).stdout)
        if again["database"] != first["database"] or not app("reader", "read"):
            raise RuntimeError("the session did not resume its org and record")
        print("The writer published offline. The reader received it, the owner caught up, and the org resumed.")
    finally:
        dev("down")


if __name__ == "__main__":
    if sys.argv[1] == "app":
        print(json.dumps(participant(*sys.argv[2:])))
    else:
        exercise(*sys.argv[1:])
