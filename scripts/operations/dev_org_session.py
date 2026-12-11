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
        result = socket_request(sock, "/v1/read", {"reads": [item]})["results"][0]
        # A database that is not open yet answers an item error and no records.
        # The caller retries. An empty list is a live database with no row.
        if "records" not in result:
            raise SystemExit(1)
        return result["records"]
    if action == "write":
        return socket_request(sock, "/v1/write", {"mutations": [{**item, "op": "create",
                                                               "record": {"text": "From the writer"}}]})
    return socket_request(sock, "/v1/x/databases", {"database": db, "action": "write_status",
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


def exercise_dev(cli):
    """One node on the LastDB Cloud DEV relay: its own DEV account, a write the relay acknowledges, then deletion."""
    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    def facts(*args):
        return json.loads(dev(*args, "--json", stdout=subprocess.PIPE).stdout)

    directory = None
    try:
        status = facts("up", "--env", "dev")
        directory = Path(status["directory"])
        node = status["nodes"][0]
        if status["relay"]["kind"] != "cloud-dev" or not status["relay"]["url"] or not node["account"] or not node["ready"]:
            raise RuntimeError(f"the node is not enrolled on LastDB Cloud DEV: {status['relay']} {node}")
        database = node["database"]
        participant_env = {"LASTDB_DEV_DATABASE_ID": database, "LASTDB_SOCKET_PATH": node["socket"]}
        os.environ.update(participant_env)
        participant("declare")
        participant("write")
        deadline = time.monotonic() + 180
        while True:
            report = json.loads(subprocess.run([cli, "--data-dir", node["home"], "status", "--json"], text=True,
                                               stdout=subprocess.PIPE, check=True).stdout)
            rows = [row for row in report["databases"]["all"] if row.get("default")]
            if rows and rows[0]["spool_head"] > 0 and rows[0]["spool_acked"] >= rows[0]["spool_head"]:
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f"the DEV relay did not acknowledge the write: {rows}")
            time.sleep(2)
        if facts("status")["nodes"][0]["account"] != node["account"]:
            raise RuntimeError("the node changed its DEV account")
        print("A session node enrolled its own DEV account and the LastDB Cloud DEV relay acknowledged its write.")
    finally:
        dev("down", "--delete")
    if directory and directory.exists():
        raise RuntimeError("down --delete left the session directory")


def exercise_org_dev(cli, source):
    """The org preset on the LastDB Cloud DEV relay: every member accepts and holds its role, then deletion."""
    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    directory = None
    try:
        dev("up", "--env", "dev", "--preset", "org", "--people-source", source)
        status = json.loads(dev("status", "--json", stdout=subprocess.PIPE).stdout)
        directory = Path(status["directory"])
        nodes = status["nodes"]
        if status["relay"]["kind"] != "cloud-dev" or not status["database"] or len(nodes) < 2:
            raise RuntimeError(f"the org is not on LastDB Cloud DEV: {status['relay']} {len(nodes)} nodes")
        if any(not node["ready"] or not node["account"] for node in nodes):
            raise RuntimeError("an org node is not ready or has no DEV account")
        print(f"The org preset ran on LastDB Cloud DEV with {len(nodes)} nodes, each with its own DEV account.")
    finally:
        dev("down", "--delete")
    if directory and directory.exists():
        raise RuntimeError("down --delete left the session directory")


if __name__ == "__main__":
    if sys.argv[1] == "dev":
        exercise_dev(sys.argv[2])
    elif sys.argv[1] == "org-dev":
        exercise_org_dev(sys.argv[2], sys.argv[3])
    elif sys.argv[1] == "app":
        print(json.dumps(participant(*sys.argv[2:])))
    else:
        exercise(*sys.argv[1:])
