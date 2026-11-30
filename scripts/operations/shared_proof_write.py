"""The one write call: applied, pending or refused by what the node's key may do.

`POST /v1/write` is the same call on every node and for every database. The node asks the one admission
function what its key may do there. A key that may write directly applies the write (HTTP 200,
`applied`). A key that may only propose signs a proposal (HTTP 202, `pending`, with the proposal's
id), and the owner publishes it. A key that may do neither is refused (HTTP 403). `change` gives the
same answers as the plain call.

One call asks what became of a write that waits (`write_status`): `pending`, `published` or
`not_accepted`, and `unknown` for an id under which this node signed no pending write. It answers for
every database by the same lines: `prove_status_call` asks it on a database with no grants, on a shared
database the node owns and on one it received, and compares the answers. The older `submission_status`
is the same call.
"""
import uuid

import v1_records as v1
from record_runs import held, require

SCHEMA = "relayproof/Note"
NO_PERMISSION = "this node holds no permission to write in this database"


def plain(node, key, note, database):
    item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=database)
    return node.post("/v1/write", {"mutations": [item]})


def change(node, key, note, database):
    mutation = {"type": "mutation", "schema": SCHEMA, "key_value": {"hash": key}, "mutation_type": "create",
                "expected": {"type": "absent"}, "record": {"id": key, "note": note}}
    return node.post("/v1/x/databases", {"action": "change", "database": database, "mutation": mutation,
                                        "idempotency_key": str(uuid.uuid4())})


def status_of(node, database, mutation_id, action="write_status"):
    """What `action` answers for `mutation_id` in `database` (None: the call names none)."""
    body = {"action": action, "mutation_id" if action == "write_status" else "mutationId": mutation_id}
    if database is not None:
        body["database"] = database
    status, reply = node.post("/v1/x/databases", body)
    return reply.get("status") if status == 200 else f"HTTP {status}"


def prove_status_call(pub, writer, pending, first):
    """2b. One status call for a write that waits, with the same answers on every database."""
    actions = ("write_status", "submission_status")
    cases = {"no grants": (pub, None), "owned, shared": (pub, pub.db), "received": (writer, pub.db)}
    never = str(uuid.uuid4())
    unknown = {label: {action: status_of(node, database, never, action) for action in actions}
               for label, (node, database) in cases.items()}
    require(all(row == dict.fromkeys(actions, "unknown") for row in unknown.values()),
            f"an id no node signed is not unknown on every database: {unknown!r}")
    require(first in ("pending", "published"), f"the write that waits was {first!r} right after its answer")
    published = {action: status_of(writer, pub.db, pending, action) for action in actions}
    require(published == dict.fromkeys(actions, "published"), f"the published write is {published!r}")
    # The owner's node signed no pending write under that id: it applied the proposal as its own entry.
    elsewhere = status_of(pub, pub.db, pending)
    require(elsewhere == "unknown", f"the node that decided the write answers {elsewhere!r} for its id")
    print("2b. the one status call (expected: the same answers on every database): an id no node signed is "
          f"unknown on {sorted(unknown)}; the write that waited was {first} right after its answer and is "
          f"published on the node that signed it; submission_status answers the same", flush=True)


def prove_write(pub, writer, reader, nodes, wait):
    """2. The plain write call applies, proposes or refuses by the grants; `change` answers the same."""
    database = pub.db
    # A key that may write directly: the owner's write is applied.
    status, reply = plain(pub, "owner-direct", "applied", database)
    require(status == 200 and reply.get("status") == "applied" and reply.get("written") == 1
            and len(reply.get("revisions") or []) == 1, f"the owner's plain write: HTTP {status} {reply!r}")
    # A key that may only propose: the write is pending, and the owner publishes it.
    status, reply = plain(writer, "direct", "by the plain call", database)
    require(status == 202 and reply.get("status") == "pending" and reply.get("mutation_id"),
            f"a write member's plain write: HTTP {status} {reply!r}")
    pending = reply["mutation_id"]
    first = status_of(writer, database, pending)
    for node in nodes:
        wait(f"{node.name} to hold the record of the plain write", lambda n=node: n.row("direct"))
    wait("the plain write to be published", lambda: writer.status(pending) == "published")
    row = pub.row("direct")
    require(held(row["record"]).get("note") == "by the plain call", f"the published record differs: {row!r}")
    prove_status_call(pub, writer, pending, first)
    # Two mutations cannot be one proposal: refused, with the reason, and nothing is signed.
    items = [v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": "two"}, database=database)
             for key in ("two-a", "two-b")]
    status, reply = writer.post("/v1/write", {"mutations": items})
    require(status == 400 and "one record at a time" in (reply.get("error") or {}).get("message", ""),
            f"a proposing write of two mutations: HTTP {status} {reply!r}")
    # A key that may do neither: refused.
    status, reply = plain(reader, "reader", "no", database)
    require(status == 403 and (reply.get("error") or {}).get("message") == NO_PERMISSION,
            f"a read member's plain write: HTTP {status} {reply!r}")
    # `change` gives the same answers.
    answers = {"owner": change(pub, "owner-change", "applied", database),
               "write member": change(writer, "change", "by the change call", database),
               "read member": change(reader, "reader-change", "no", database)}
    shown = {who: (status, reply.get("status")) for who, (status, reply) in answers.items()}
    require(shown == {"owner": (200, "applied"), "write member": (202, "pending"), "read member": (403, None)},
            f"change does not answer as the plain call: {answers!r}")
    for node in nodes:
        wait(f"{node.name} to hold the record of the change call", lambda n=node: n.row("change"))
    print("2. the plain write call by permission: owner 200 applied; write member 202 pending, published "
          f"on {len(nodes)} nodes; two mutations 400; read member 403; change answers the same {shown}", flush=True)
    return pending
