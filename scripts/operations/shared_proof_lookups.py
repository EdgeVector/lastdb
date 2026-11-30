"""Step 8e of shared_database_proof.py: alternate-key lookups are ready before a caught-up node serves.

The same check as `personal_proof_lookups.py` makes for the personal database (step 16b), for a shared
database. An app declares an alternate key over one schema of the database on one device
(`PUT /v1/x/alternate-keys` with `database`). The lookups of the key are kept on that device only and are
derived from its store. When a snapshot takes the place of the store, LastDB builds them again from the
new store, and the start waits for that before the node serves. So the first call after the start finds
the key `ready`, and the first read through the key returns every record of the schema, the ones that
came with the snapshot too.

Every database takes the declaration, whatever this node may do there: the lookups are derived from the
store this device holds. The second publisher device (a shared database the node owns) and member A (a
database it received) each declare the key before they fall behind, and `ready_at_once` holds each to
the check after its start.
"""
import time
from urllib.parse import quote

from record_runs import require

PATH = "/v1/x/alternate-keys"
NAME = "every"
EVERY = {"hash": {"literal": NAME}, "range": [{"field": "id"}], "missing": "omit"}


def state(member, schema):
    """The declared key as the node reports it, in one call."""
    status, reply = member.post(f"{PATH}?schema={quote(schema)}&database={member.db}", None, method="GET")
    require(status == 200, f"{member.name}: GET {PATH} failed: {status} {reply!r}")
    found = [key for key in reply["keys"] if key["name"] == NAME]
    require(len(found) == 1, f"{member.name} does not report the declared key: {reply!r}")
    return found[0]


def declare(member, schema):
    """Declare the key on `member` for its shared database and wait until it is built."""
    body = {"schema": schema, "database": member.db, "keys": {NAME: EVERY}}
    status, reply = member.post(PATH, body, method="PUT")
    require(status == 200, f"{member.name}: PUT {PATH} failed: {status} {reply!r}")
    deadline = time.monotonic() + 60
    while state(member, schema)["state"] != "ready":
        require(time.monotonic() < deadline, f"{member.name}: the declared key did not build")
        time.sleep(0.1)


def keys(member, schema, through_the_key):
    """The key of every record of the schema: from its key listing, or read through the declared key."""
    found, cursor = [], None
    while True:
        read = {"schema": schema, "keys_only": True, "database": member.db}
        if through_the_key:
            read.update(via=NAME, range={"hash": NAME})
        if cursor is not None:
            read["cursor"] = cursor
        status, reply = member.post("/v1/read", {"reads": [read]})
        page = (reply.get("results") or [{}])[0]
        require(status == 200 and "keys" in page, f"{member.name}: a read of the keys failed: {status} {reply!r}")
        found.extend(key["hash"] for key in page["keys"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return sorted(found)


def ready_at_once(member, schema):
    """Right after a start: the key is ready in the first call, and the first read through it is whole."""
    found = state(member, schema)
    require(found["state"] == "ready", f"{member.name}: the key was not ready when the node served: {found!r}")
    through, held = keys(member, schema, True), keys(member, schema, False)
    require(through == held and held,
            f"{member.name}: the key gives {len(through)} records and the schema holds {len(held)}")
    require(found["entries"] == len(held),
            f"{member.name}: the key reports {found['entries']} entries for {len(held)} records")
    return {"state": found["state"], "entries": found["entries"], "records": len(held)}
