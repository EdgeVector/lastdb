"""Step 12b of shared_database_proof.py: every database serves the same reads.

The store of a database keeps its own numbered list of changes, whoever signed the entries it applied.
So `POST /v1/x/changes` answers for every database of a node by the same lines: one with no grants (the
default database), a shared database this node owns, and a database it received. The proof runs the same
case on the three and prints them side by side: the head is read, one record is written by the node that
may write it directly, and the list of this node names the record's key after that head.
"""
import json
import time

from harness import send_unix_request
from record_runs import definition, require
import v1_records as v1

SCHEMA = "relayproof/Note"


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


def write(pub, key, databases):
    for database in databases:
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": "followed"}, database=database)
        code, reply = pub.post("/v1/write", {"mutations": [item]})
        require(code == 200 and reply.get("status") == "applied", f"the write of {key}: HTTP {code} {reply!r}")


def prove_reads(pub, member, reader, wait, default):
    """12b. The list of changes and an alternate key on every database of a node."""
    shared = str(pub.db)
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Shared proof ")
    schema.pop("source", None)
    pub.act(action="declare_schema", database=default, schema=schema)
    cases = {"received, write member": (member, shared), "received, read member": (reader, shared),
             "owned, shared": (pub, shared), "no grants": (pub, default)}
    heads = {label: changes(node, database, 0, limit=0)["head"] for label, (node, database) in cases.items()}
    stamp = str(int(time.time()))
    write(pub, f"follow-{stamp}", (default, shared))
    rows = {}
    for label, (node, database) in cases.items():
        wait(f"the list of changes of {label} on {node.name} to name the written record",
             lambda n=node, d=database, h=heads[label]: names(n, d, h, f"follow-{stamp}"))
        rows[label] = {"changes": 200, "named_after_head": True}
    print("12b. the same reads on every database (expected for each: /v1/x/changes answers 200 and names a "
          "record written after the head that was read):", flush=True)
    for label, row in rows.items():
        print(f"  {label:<22} on {cases[label][0].name:<12} changes {row['changes']}, named after the head "
              f"{row['named_after_head']}", flush=True)
    require(len({(row["changes"], row["named_after_head"])
                 for row in rows.values()}) == 1, f"the databases did not answer the same: {rows!r}")
    return rows
