"""The alternate-keys extension: keys a device declares from record fields.

PUT /v1/x/alternate-keys declares the keys of one schema. The node builds the
entries from the records, then keeps them current from the change list, so a
write sends nothing for these keys. A read with `via` returns the records whose
fields give that key now. A name is read only from this declaration. Removing
it refuses the read. Addresses a schema still requires on each write are not
an index.
"""
import json
import time
from urllib.parse import quote

from harness import send_unix_request
from record_app_api_calls import BY_ID, by_id, delete, read, replace, stored, write
from record_runs import require

PATH = "/v1/x/alternate-keys"
BY_VALUE = {"hash": {"field": "bucket"}, "range": [{"field": "value"}]}
FROM_FIELDS = {"hash": {"field": "bucket"}, "range": [{"field": "id"}]}
EVERY_ID = {"hash": {"literal": "ak-all"}, "range": [{"field": "id"}], "missing": "omit"}


def call(node, method, target, body=None):
    headers = {"Content-Type": "application/json"}
    status, raw, _, _, _ = send_unix_request(node.socket, method, target, body, headers)
    return status, json.loads(raw)


def declare(node, keys, schema=BY_ID):
    status, reply = call(node, "PUT", PATH, {"schema": schema, "keys": keys})
    require(status == 200 and sorted(key["name"] for key in reply["keys"]) == sorted(keys),
            f"PUT {PATH} did not declare {sorted(keys)} for {schema}: {status} {reply!r}")
    return reply


def ready(node, schema=BY_ID, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        status, reply = call(node, "GET", f"{PATH}?schema={quote(schema)}")
        require(status == 200, f"GET {PATH} failed: {status} {reply!r}")
        if all(key["state"] == "ready" for key in reply["keys"]):
            return {key["name"]: key for key in reply["keys"]}
        require(time.monotonic() < deadline, "the declared keys did not build: " + repr(reply))
        time.sleep(0.1)


def via(node, name, selector, **extra):
    page = read(node, {"schema": BY_ID, "via": name, "range": selector, **extra})[0]
    require("error" not in page, f"a read through {name} {selector!r} failed: {page!r}")
    rows = page["keys"] if extra.get("keys_only") else [row["key"] for row in page["records"]]
    return sorted(key["hash"] for key in rows)


def exercise(node):
    write(node, by_id("ak1", "ak-b", "x1"), by_id("ak2", "ak-b", "y1"))
    declare(node, {"by_value": BY_VALUE})
    built = ready(node)["by_value"]
    require(built["entries"] >= 2 and built["definition"] == BY_VALUE,
            "the built key reports other counts or another definition: " + repr(built))
    require(via(node, "by_value", {"hash": "ak-b"}) == ["ak1", "ak2"]
            and via(node, "by_value", {"hash": "ak-b", "prefix": "x"}) == ["ak1"]
            and via(node, "by_value", {"hash": "ak-b"}, keys_only=True) == ["ak1", "ak2"],
            "a read through a declared key returned other records")
    write(node, replace("ak1", "ak-b", "z1", stored(node, "ak1")["revision"]))
    require(via(node, "by_value", {"hash": "ak-b", "prefix": "z"}) == ["ak1"]
            and via(node, "by_value", {"hash": "ak-b", "prefix": "x"}) == [],
            "a read right after a write did not see the write through the declared key")
    write(node, delete(BY_ID, {"hash": "ak2"}, stored(node, "ak2")["revision"]))
    require(via(node, "by_value", {"hash": "ak-b"}) == ["ak1"], "a deleted record still reads")
    again = declare(node, {"by_value": BY_VALUE})
    require([key["state"] for key in again["keys"]] == ["ready"], "the same key set built again")
    declare(node, {"by_value": BY_VALUE, "by_bucket": EVERY_ID})
    ready(node)
    require("ak1" in via(node, "by_bucket", {"hash": "ak-all"})
            and via(node, "by_bucket", {"hash": "ak-b"}) == [],
            "a name the schema declares was not read from the device's key")
    for keys in [{"bad": {"hash": {"field": "no_such_field"}}}, {"primary": BY_VALUE},
                 {"bad": {"hash": {"literal": "a", "field": "id"}}}]:
        status, reply = call(node, "PUT", PATH, {"schema": BY_ID, "keys": keys})
        require(status == 400 and reply["error"]["code"] == "invalid_request",
                f"PUT {PATH} {keys!r} was not refused: {status} {reply!r}")
    status, reply = call(node, "GET", PATH)
    require(status == 400, f"GET {PATH} without a schema was not refused: {status} {reply!r}")
    declare(node, {})
    for name in ("by_bucket", "by_value"):
        gone = read(node, {"schema": BY_ID, "via": name, "range": {"hash": "ak-b"}})[0]
        require(gone.get("error", {}).get("code") == "invalid_request",
                f"a read through removed key {name} was not refused: " + repr(gone))
    write(node, delete(BY_ID, {"hash": "ak1"}, stored(node, "ak1")["revision"]))
    print("App API alternate-keys extension: build, read through the key, read after a write, "
          "the same set again, a device key in place of a schema address, refusals, and "
          "removal passed", flush=True)
