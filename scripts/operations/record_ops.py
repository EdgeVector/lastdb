"""Owner request counts, checked after the app API proof's own calls."""
import json
from pathlib import Path

from record_runs import require
import record_app_api_calls
import v1_records as v1
from harness import send_unix_request

APP = "opsproof"
BY_ID = record_app_api_calls.BY_ID
BY_BUCKET = record_app_api_calls.BY_BUCKET


def check(node):
    registered = node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION,
        "app": APP,
        "access": {"read": [BY_ID, BY_BUCKET], "write": [BY_ID], "extensions": []},
    })[0]
    require(registered.get("app") == APP, "ops proof app was not registered: " + repr(registered))
    apps = Path(node.socket).with_name("apps.sock")
    status, reply = app_call(apps, "POST", "/app/read", {"reads": [
        {"kind": "key", "schema": BY_ID, "key": {"hash": "dup"}},
        {"kind": "key", "schema": BY_ID, "key": {"hash": "one"}},
        {"kind": "key", "schema": BY_BUCKET, "key": {"hash": "bk", "range": "a"}},
    ]})
    require(status == 200, f"ops proof read failed: {status} {reply!r}")
    status, reply = app_call(apps, "POST", "/app/write", {"mutations": [
        record_app_api_calls.by_id("ops-1", "b", "v"),
        record_app_api_calls.by_id("ops-2", "b", "v"),
    ]})
    require(status == 200 and reply.get("written") == 2,
            f"ops proof write failed: {status} {reply!r}")
    status, reply = app_call(apps, "POST", "/app/write", {"mutations": [
        v1.create_item(BY_BUCKET, {"hash": "bk", "range": "ops-no"},
                       {"id": "ops-no", "bucket": "bk", "value": "v"}),
    ]})
    require(status == 403 and reply.get("error", {}).get("code") == "permission_denied",
            f"ops proof refused write was not permission_denied: {status} {reply!r}")
    status, reply = app_call(apps, "GET", "/api/query", None, unchecked=True)
    require(status == 404 and reply.get("error", {}).get("code") == "not_found",
            f"ops proof deleted route was not not_found: {status} {reply!r}")
    status, reply = app_call(apps, "POST", "/app/x/databases", {"action": "list"})
    require(status == 403 and reply.get("error", {}).get("code") == "permission_denied",
            f"ops proof databases extension was not permission_denied: {status} {reply!r}")
    payload = node.call("/api/ops")[0]
    calls = [row for row in payload.get("calls") or [] if row.get("caller") == APP]
    schemas = [row for row in payload.get("schemas") or [] if row.get("caller") == APP]
    require(len(calls) == 4, f"ops proof call rows: {calls!r}")
    require(len(schemas) == 4, f"ops proof schema rows: {schemas!r}")
    # /api/ops labels a known route by its current (versioned) path and an unknown path as sent.
    read = one(calls, call=v1.contract.current_path("/app/read"))
    write = one(calls, call=v1.contract.current_path("/app/write"))
    query = one(calls, call="/api/query")
    databases = one(calls, call=v1.contract.current_path("/app/x/databases"))
    require(read["count"] == 1 and read["items"] == 3 and read["client"] is None
            and read["refused"] == {}, f"read counts: {read!r}")
    require(write["count"] == 2 and write["items"] == 3 and write["client"] is None
            and write["refused"] == {"permission_denied": 1}, f"write counts: {write!r}")
    require(query["count"] == 1 and query["items"] == 1 and query["client"] is None
            and query["refused"] == {"not_found": 1}, f"deleted route: {query!r}")
    require(databases["count"] == 1 and databases["items"] == 1 and databases["client"] is None
            and databases["refused"] == {"permission_denied": 1},
            f"databases extension: {databases!r}")
    schema(schemas, "read", BY_ID, 2)
    schema(schemas, "read", BY_BUCKET, 1)
    schema(schemas, "write", BY_ID, 2)
    schema(schemas, "write", BY_BUCKET, 1)
    uptime = payload.get("uptime_secs")
    require(isinstance(uptime, int) and not isinstance(uptime, bool), f"uptime: {uptime!r}")
    status, reply = app_call(apps, "GET", "/api/ops", None, unchecked=True)
    require(status == 404 and reply.get("error", {}).get("code") == "not_found",
            f"the app socket served request counts: {status} {reply!r}")
    print("Request counts: the registered app's reads and writes, a refused write, "
          "a deleted route, and a refused databases extension are on the owner route, "
          "and the app socket does not serve the counts",
          flush=True)


def app_call(sock, method, path, body, *, unchecked=False):
    # Look up the wrapped sender at call time, after the schema install.
    status, raw, _, _, _ = record_app_api_calls.send_unix_request(
        sock, method, path, body,
        {"Content-Type": "application/json", "X-LastDB-App": APP}, unchecked=unchecked)
    try:
        reply = json.loads(raw) if raw else {}
    except json.JSONDecodeError as error:
        raise RuntimeError(f"{method} {path} returned non-JSON: {raw[:300]!r}") from error
    return status, reply


def one(rows, call):
    found = [row for row in rows if row.get("call") == call]
    require(len(found) == 1, f"expected one {call} row in {rows!r}")
    return found[0]


def schema(rows, op, name, items):
    found = [row for row in rows if row.get("op") == op and row.get("schema") == name]
    require(len(found) == 1, f"expected one {op} {name} row in {rows!r}")
    got = found[0]
    require(got["items"] == items and got["client"] is None, f"{op} {name}: {got!r}")


def app_client(node):
    """App-socket X-LastDB-Client is kept in /api/ops, and missing X-LastDB-App falls back to it."""
    sock = Path(node.socket).with_name("apps.sock")
    read_body = {"reads": [{"kind": "key", "schema": BY_ID, "key": {"hash": "dup"}}]}
    status, raw, _, _, _ = send_unix_request(
        sock, "POST", "/app/read", read_body,
        {"Content-Type": "application/json", "X-LastDB-App": "opsproof", "X-LastDB-Client": "papercut"})
    require(status == 200 and json.loads(raw)["results"][0]["records"], f"app client read failed: {status} {raw!r}")
    status, _, _, _, _ = send_unix_request(
        sock, "POST", "/app/read", read_body, {"Content-Type": "application/json", "X-LastDB-Client": "papercut-only"})
    require(status == 403, f"expected 403 without X-LastDB-App: {status}")
    ops = node.call("/api/ops")[0]
    calls, schemas = ops.get("calls") or [], ops.get("schemas") or []
    require(any(r.get("caller") == "opsproof" and r.get("client") == "papercut" and r.get("call") == v1.contract.current_path("/app/read") for r in calls), f"missing app client call row: {calls!r}")
    require(any(r.get("caller") == "opsproof" and r.get("client") == "papercut" and r.get("schema") == BY_ID for r in schemas), f"missing app client schema row: {schemas!r}")
    require(any(r.get("caller") == "papercut-only" and r.get("client") == "papercut-only" and r.get("call") == v1.contract.current_path("/app/read") for r in calls), f"missing client fallback call row: {calls!r}")
    print("App ops attribution: X-LastDB-Client is recorded for app-socket callers", flush=True)
