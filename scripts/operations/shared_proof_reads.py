"""Step 12b of shared_database_proof.py: every database serves the same reads.

The store of a database keeps its own numbered list of changes and runs its own alternate-key follower,
whoever signed the entries it applied. So `POST /v1/x/changes` and `/v1/x/alternate-keys` answer for
every database of a node by the same lines: one with no grants (the default database), a shared
database this node owns, and a database it received. The proof runs the same case on the three and
prints them side by side:

- the list of changes: the head is read, one record is written by the node that may write it directly,
  and the list of this node names the record's key after that head;
- an alternate key: the node declares one key over the schema (kept on this device only), waits until
  it is built, and reads every record of the schema through it.
"""
import json
import time
from urllib.parse import quote

from harness import send_unix_request
from record_runs import definition, require
import v1_records as v1

SCHEMA = "relayproof/Note"
PATH = "/v1/x/alternate-keys"
NAME = "all"
ALL = {"hash": {"literal": NAME}, "range": [{"field": "id"}], "missing": "omit"}


def changes(node, database, after, limit=None):
    """One page of the list of changes of `database` on `node`, by the owner socket."""
    body = {"after": after, "database": database}
    if limit is not None:
        body["limit"] = limit
    status, raw, _, _, _ = send_unix_request(node.node.socket, "POST", "/v1/x/changes", body,
                                             {"Content-Type": "application/json"})
    reply = json.loads(raw) if raw else {}
    require(status == 200, f"{node.name}: /v1/x/changes of {database[:8]} answered HTTP {status} {reply!r}")
    return reply


def names(node, database, after, key):
    """True when the list of `node` names `key` of the schema after position `after`."""
    while True:
        page = changes(node, database, after)
        if any(row["schema"] == SCHEMA and row["key"]["hash"] == key for row in page["changes"]):
            return True
        if page["through"] >= page["head"] or not page["changes"]:
            return False
        after = page["through"]


def key_state(node, database):
    path = f"{PATH}?schema={quote(SCHEMA)}&database={database}"
    status, reply = node.post(path, None, method="GET")
    require(status == 200, f"{node.name}: GET {PATH} of {database[:8]} answered HTTP {status} {reply!r}")
    found = [key for key in reply["keys"] if key["name"] == NAME]
    require(len(found) == 1, f"{node.name} does not report the declared key: {reply!r}")
    return found[0]


def listed(node, database, through_the_key):
    """The key of every record of the schema: from its key listing, or read through the declared key."""
    found, cursor = [], None
    while True:
        read = {"schema": SCHEMA, "keys_only": True, "database": database}
        if through_the_key:
            read.update(via=NAME, range={"hash": NAME})
        if cursor is not None:
            read["cursor"] = cursor
        status, reply = node.post("/v1/read", {"reads": [read]})
        page = (reply.get("results") or [{}])[0]
        require(status == 200 and "keys" in page, f"{node.name}: a read of the keys failed: {status} {reply!r}")
        found.extend(key["hash"] for key in page["keys"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return sorted(found)


def through_a_key(node, database, wait):
    """Declare the key on `node`, wait until it is built, and read every record through it."""
    status, reply = node.post(PATH, {"schema": SCHEMA, "database": database, "keys": {NAME: ALL}}, method="PUT")
    require(status == 200, f"{node.name}: PUT {PATH} of {database[:8]} answered HTTP {status} {reply!r}")
    wait(f"{node.name} to build the declared key", lambda: key_state(node, database)["state"] == "ready")

    def whole():
        through, held = listed(node, database, True), listed(node, database, False)
        return len(held) if held and through == held else None
    return wait(f"{node.name} to read every record through the declared key", whole)


def prove_reads(pub, member, wait, default):
    """12b. The list of changes and an alternate key on every database of a node."""
    shared = str(pub.db)
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Shared proof ")
    schema.pop("source", None)
    pub.act(action="declare_schema", database=default, schema=schema)
    cases = {"no grants": (pub, default), "owned, shared": (pub, shared), "received": (member, shared)}
    heads = {label: changes(node, database, 0, limit=0)["head"] for label, (node, database) in cases.items()}
    stamp = str(int(time.time()))
    for database in (default, shared):
        key = f"follow-{stamp}"
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": "followed"}, database=database)
        code, reply = pub.post("/v1/write", {"mutations": [item]})
        require(code == 200 and reply.get("status") == "applied", f"the write of {key}: HTTP {code} {reply!r}")
    rows = {}
    for label, (node, database) in cases.items():
        wait(f"the list of changes of {label} on {node.name} to name the written record",
             lambda n=node, d=database, h=heads[label]: names(n, d, h, f"follow-{stamp}"))
        rows[label] = {"changes": 200, "named_after_head": True,
                       "records_through_the_key": through_a_key(node, database, wait)}
    print("12b. the same reads on every database (expected for each: /v1/x/changes answers 200 and names a "
          "record written after the head that was read; a declared alternate key builds and reads every "
          "record of the schema):", flush=True)
    for label, row in rows.items():
        print(f"  {label:<14} on {cases[label][0].name:<12} changes {row['changes']}, named after the head "
              f"{row['named_after_head']}; records read through the declared key: "
              f"{row['records_through_the_key']}", flush=True)
    require(len({(row["changes"], row["named_after_head"]) for row in rows.values()}) == 1,
            f"the databases did not answer the same: {rows!r}")
    return rows
