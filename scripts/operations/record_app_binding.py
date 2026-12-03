"""Exercise database-bound app sockets on the fresh record-home node."""

import json
from pathlib import Path

from harness import send_unix_request
from record_runs import require


APP = "bindingproof"


def call(socket, path, body, app=APP):
    headers = {"Content-Type": "application/json", "X-LastDB-App": app}
    status, raw, *_ = send_unix_request(socket, "POST", path, body, headers)
    return status, json.loads(raw)


def create(socket, value):
    item = {
        "schema": "RecordById", "key": {"hash": "app-binding"}, "op": "create",
        "record": {"id": "app-binding", "bucket": "binding", "value": value},
    }
    status, result = call(socket, "/v1/write", {"mutations": [item]})
    require(status == 200 and result.get("written") == 1, f"app write failed: {result}")


def read(socket, **extra):
    item = {"schema": "RecordById", "key": {"hash": "app-binding"}, **extra}
    status, reply = call(socket, "/v1/read", {"reads": [item]})
    require(status == 200, f"app read failed: {reply}")
    return reply["results"][0]


def exercise(node):
    base = (node.root / APP / "data").resolve()
    base.mkdir(parents=True)
    access = {"read": ["RecordById"], "write": ["RecordById"], "extensions": ["changes", "databases"]}
    node.call("/api/apps/register", {"app": APP, "data": str(base), "access": access})
    normal = Path(node.socket).with_name("apps.sock")
    binding = node.call("/api/apps/bind", {"app": APP, "database": "work"})[0]
    bound = Path(binding["socket"])
    require(bound != normal and bound.is_socket(), "binding did not return a separate live socket")
    rows = node.call("/api/databases")[0]["databases"]
    work_id = next(row["id"] for row in rows if row["name"] == "work")
    require(binding["data_dir"] == str(base / "databases" / work_id), "the app data directory is not bound to the database")
    rebound = node.call("/api/apps/bind", {"app": APP, "database": work_id})[0]
    require(rebound == binding, "the database alias and ID did not reuse a binding")

    create(normal, "personal")
    create(bound, "work")
    require(read(normal)["records"][0]["record"]["value"] == "personal", "a bound write changed personal")
    require(read(bound)["records"][0]["record"]["value"] == "work", "bound read did not reach its database")
    require(read(bound, database="work")["records"][0]["record"]["value"] == "work", "matching selector was refused")
    require(read(bound, database="notes")["error"]["code"] == "permission_denied", "another database was reachable")

    status, reply = call(bound, "/v1/x/databases", {"action": "list"})
    require(status == 200 and [(row["id"], row["default"]) for row in reply["databases"]] == [(work_id, True)],
            "the bound database list must name only the selected database as default")
    status, reply = call(bound, "/v1/read", {"reads": [{"schema": "RecordByBucket", "key": {"hash": "app-binding"}}]})
    require(status == 200 and reply["results"][0]["error"]["code"] == "permission_denied",
            "bound socket widened the app grant")

    node.call("/api/apps/unregister", {"app": APP})
    status, _ = call(bound, "/v1/read", {"reads": [{"schema": "RecordById", "key": {"hash": "app-binding"}}]})
    require(status == 403, "bound app socket kept a revoked grant")
    print("App database binding: independent records, scoped listing and preserved grants passed", flush=True)
