"""Step 16b of personal_database_proof.py: alternate-key lookups are ready before a caught-up node serves.

A device declares an alternate key over one schema (`PUT /v1/x/alternate-keys`). The lookups of the key
are kept on that device only and are derived from its store. When a snapshot takes the place of the
store, LastDB builds them again from the new store, and the start waits for that before the node serves.
So the first call after the start finds the key `ready`, and the first read through the key returns
every record of the schema, the ones that came with the snapshot too.
"""
import json
import time
from urllib.parse import quote

from harness import send_unix_request
from personal_proof_nodes import ALPHA
from record_runs import require
import v1_records as v1

PATH = "/v1/x/alternate-keys"
NAME = "every"
EVERY = {"hash": {"literal": NAME}, "range": [{"field": "id"}], "missing": "omit"}


def state(device):
    """The declared key as the node reports it, in one call."""
    headers = {"Content-Type": "application/json"}
    status, raw, *_ = send_unix_request(device.node.socket, "GET", f"{PATH}?schema={quote(ALPHA)}", None, headers)
    require(status == 200, f"GET {PATH} failed: {status} {raw!r}")
    found = [key for key in json.loads(raw)["keys"] if key["name"] == NAME]
    require(len(found) == 1, f"the node does not report the declared key: {raw!r}")
    return found[0]


def declare(device):
    """Declare the key on `device` and wait until it is built."""
    headers = {"Content-Type": "application/json"}
    body = {"schema": ALPHA, "keys": {NAME: EVERY}}
    status, raw, *_ = send_unix_request(device.node.socket, "PUT", PATH, body, headers)
    require(status == 200, f"PUT {PATH} failed: {status} {raw!r}")
    deadline = time.monotonic() + 60
    while state(device)["state"] != "ready":
        require(time.monotonic() < deadline, "the declared key did not build")
        time.sleep(0.1)


def ready_at_once(device):
    """Right after a start: the key is ready in the first call, and the first read through it is whole."""
    found = state(device)
    require(found["state"] == "ready", f"the key was not ready when the node served: {found!r}")
    through, cursor = [], None
    while True:
        read = {"schema": ALPHA, "via": NAME, "range": {"hash": NAME}, "keys_only": True}
        if cursor is not None:
            read["cursor"] = cursor
        page = v1.read_items(device.node, [read], strict=False)[0]
        require("error" not in page, f"the first read through the key failed: {page!r}")
        through.extend(key["hash"] for key in page["keys"])
        cursor = page.get("next_cursor")
        if cursor is None:
            break
    through.sort()
    held = sorted(device.keys(ALPHA))
    require(through == held and held, f"the key gives {len(through)} records and the schema holds {len(held)}")
    require(found["entries"] == len(held), f"the key reports {found['entries']} entries for {len(held)} records")
    return {"state": found["state"], "entries": found["entries"], "records": len(held)}
