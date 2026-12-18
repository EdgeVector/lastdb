"""Admin calls and the TTL job, for every database of a node.

An owner route that acts on one store runs on the database its request names: the `database` query
parameter of a GET, the `database` member of a POST body. A request that names none acts on the default database. The TTL job runs over every open database. It erases where this node may
write records directly; where it may not, the node that may runs the job and its erasures arrive with
the log. This step runs the same calls on a database with no grants (the default one), on a shared
database the node owns and on one it received, and prints them side by side.
"""
import json
import time

from harness import send_unix_request
from record_runs import definition, require
import v1_records as v1

SCHEMA = "relayproof/Note"
TTL_SECONDS = 1
# The nodes of this proof sweep every `SWEEP_SECONDS` (`LASTDB_TTL_SWEEP_INTERVAL_SECS`).
SWEEP_SECONDS = 2


def call(node, method, path, database=None, body=None):
    """One owner-socket call that names `database` (None: it names none). HTTP status and the reply."""
    if database is not None and method == "GET":
        path = f"{path}{'&' if '?' in path else '?'}database={database}"
    elif database is not None:
        body = {**(body or {}), "database": database}
    headers = {"Content-Type": "application/json"} if body is not None else {}
    status, raw, _, _, _ = send_unix_request(node.node.socket, method, path, body, headers)
    try:
        return status, json.loads(raw) if raw else {}
    except ValueError:
        return status, {"raw": raw.decode("utf-8", "replace")}


def admin_row(node, database, label):
    """Native status, schema report, flush and delete ledger of one database: each answers HTTP 200."""
    status, native = call(node, "GET", "/api/db/storage", database)
    require(status == 200 and native["native_disk"]["writer_failed"] is False,
            f"{label}: native-status answered HTTP {status} {native!r}")
    status, schemas = call(node, "GET", "/api/db/schemas", database)
    require(status == 200, f"{label}: db schemas answered HTTP {status} {schemas!r}")
    names = sorted(row["schema_name"] for row in schemas["schema_storage"]["per_schema"])
    status, flush = call(node, "POST", "/api/db/flush", database)
    require(status == 200 and flush.get("durable") is True, f"{label}: flush answered HTTP {status} {flush!r}")
    status, ledger = call(node, "GET", "/api/db/delete-ledger", database)
    require(status == 200, f"{label}: delete-ledger answered HTTP {status} {ledger!r}")
    status, index = call(node, "POST", "/api/db/alternate-keys", database, {"action": "check"})
    require(status == 200 and isinstance(index["alternate_index"]["schemas"], list),
            f"{label}: alternate-index check answered HTTP {status} {index!r}")
    return {"native_status": 200, "flush": 200, "schemas": names, "ledger": 200}


def swept(node, database):
    """How many records the TTL job of `node` erased in `database`, by its delete ledger."""
    status, reply = call(node, "GET", "/api/db/delete-ledger", database)
    require(status == 200, f"{node.name}: delete-ledger answered HTTP {status} {reply!r}")
    return sum(row.get("records_erased", 0) for row in reply["delete_ledger"]["entries"]
               if str(row.get("caller", "")).startswith("ttl-sweep"))


def set_ttl(node, database, label):
    status, reply = call(node, "POST", "/api/db/schema-retention", database,
                         {"action": "set", "schema": SCHEMA, "ttl_ms": TTL_SECONDS * 1000})
    require(status == 200 and reply["retention_policy"]["ttl_ms"] == TTL_SECONDS * 1000,
            f"{label}: the retention policy was not set: HTTP {status} {reply!r}")


def held(node, key, database):
    status, reply = node.post("/app/read", {"reads": [v1.point(SCHEMA, {"hash": key}, database=database)]})
    return status == 200 and bool((reply.get("results") or [{}])[0].get("records"))


def prove_admin(pub, member, wait, default):
    """13. Admin calls and the TTL job act on the database a request names, whichever it is."""
    shared = str(pub.db)
    cases = {"no grants": (pub, default), "owned, shared": (pub, shared), "received": (member, shared)}
    rows = {label: admin_row(node, database, label) for label, (node, database) in cases.items()}
    unnamed = admin_row(pub, None, "no database named")
    require(unnamed == rows["no grants"], f"a call that names no database differs from one that names "
            f"the default id: {unnamed!r} != {rows['no grants']!r}")
    require(SCHEMA in rows["owned, shared"]["schemas"] and SCHEMA in rows["received"]["schemas"],
            f"the schema report of the shared database does not hold {SCHEMA}: {rows!r}")
    status, reply = call(pub, "GET", "/api/db/storage", "0" * 64)
    require(status == 404, f"an admin call for a database the node does not hold: HTTP {status} {reply!r}")

    # The TTL job. The store keeps the age of a record written after its policy was set.
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Shared proof ")
    schema.pop("source", None)
    pub.act(action="declare_schema", database=default, schema=schema)

    def write(key, note, database):
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=database)
        code, reply = pub.post("/app/write", v1.contract.write_request([item]))
        require(code == 200 and reply.get("status") == "applied",
                f"the write of {key}: HTTP {code} {reply!r}")

    # A received database: this node may not write records directly, so its own job erases nothing.
    set_ttl(member, shared, "received")
    write("kept", "under the policy of the member alone", pub.db)
    wait(f"{member.name} to hold the record under its own policy", lambda: held(member, "kept", shared))
    time.sleep(TTL_SECONDS + 2 * SWEEP_SECONDS)
    own = swept(member, shared)
    require(held(member, "kept", shared) and own == 0,
            f"{member.name} erased a record of a database it may not write directly: {own}")
    # The default database and the shared one this node owns: the job erases in each, and the
    # erasure of the shared one reaches the member with the log.
    set_ttl(pub, None, "no grants")
    set_ttl(pub, shared, "owned, shared")
    write("ttl", "expires", None)
    write("ttl", "expires", pub.db)
    wait("the TTL job to erase the record of the default database", lambda: not held(pub, "ttl", None))
    wait("the TTL job to erase the record of the shared database", lambda: not held(pub, "ttl", shared))
    wait(f"{member.name} to hold no expired record", lambda: not held(member, "ttl", shared))
    erased = {"no grants": swept(pub, default), "owned, shared": swept(pub, shared), "received": own}
    require(erased["no grants"] > 0 and erased["owned, shared"] > 0,
            f"the delete ledgers do not show the job of each database: {erased!r}")
    print("13. admin calls and the TTL job by database (expected for each: native-status, schemas, flush and "
          "delete-ledger answer 200; the job erases where this node may write directly, and a node that may not "
          "erases nothing by its own job):", flush=True)
    for label, row in rows.items():
        print(f"  {label:<14} on {cases[label][0].name:<12} native-status {row['native_status']}, flush "
              f"{row['flush']}, {len(row['schemas'])} schemas, ledger {row['ledger']}; erased by this node's "
              f"job: {erased[label]}; the expired record is gone: True", flush=True)
    return {"cases": {label: {**row, "erased_by_own_job": erased[label]} for label, row in rows.items()}}
