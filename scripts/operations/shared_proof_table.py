"""The one table of a node: many received databases, and a database that does not open.

A database whose store does not open does not stop the node. The rule is the same for every
database: the node starts, the database is in its table with the cause, a request to it gets that
cause as a refusal that can be tried again (HTTP 503 on an owner route, the item error `busy` on
`/app/read`), `/api/status` and `lastdb status` name it, the other databases serve, and the
next start opens it again. `prove_unavailable` runs the same case for a database the node received,
a shared database it owns and its default database, and prints them side by side.
"""
import json
import os
import subprocess

from harness import send_unix_request
from record_runs import require
from shared_proof_accountless import prove_accountless
from shared_proof_admin import prove_admin
from shared_proof_many import prove_many_received
from shared_proof_permission import prove_permission
from shared_proof_reads import prove_reads
from shared_proof_status import prove_status
import v1_records as v1

SCHEMA = "relayproof/Note"
UNAVAILABLE = "is unavailable on this node"


def read(member, database):
    """What a read of the seed record in `database` (None: the default one) answers, and the reply text.

    200: the record. 503: the refusal of a database that is not open, which `/app/read` gives for the item
    (code `busy`) in a reply of HTTP 200. Anything else: the HTTP status, or 0 for another item error.
    """
    status, reply = member.post("/app/read", {"reads": [v1.point(SCHEMA, {"hash": "seed"}, database=database)]})
    text = json.dumps(reply)
    if status != 200:
        return status, text
    result = (reply.get("results") or [{}])[0]
    if result.get("records"):
        return 200, text
    busy = (result.get("error") or {}).get("code") == "busy"
    return (503 if busy else 0), text


def native_status(member):
    """HTTP status and reply text of the owner route that reads the store of the default database."""
    status, raw, _, _, _ = send_unix_request(member.node.socket, "GET", "/api/db/native-status", None, {})
    return status, raw.decode("utf-8", "replace")


def status_of(member):
    """`databases` of `/api/status`, and the text of `lastdb status`."""
    databases = member.node.call("/api/status")[0]["status"]["databases"]
    env = {name: value for name, value in os.environ.items() if not name.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(member.node.socket), LASTDB_HOME=str(member.node.home))
    shown = subprocess.run([str(member.cli), "status"], capture_output=True, text=True, timeout=60,
                           check=False, env=env)
    return databases, shown.stdout


def default_id(member):
    """The id of the database a request reaches when it names none."""
    rows = member.act(action="list")["databases"]
    return next(row["id"] for row in rows if row.get("default") is True)


def one_case(member, label, database, folder, wait):
    """Start `member` with the store folder of `database` unreadable, check the rule, and start it whole again."""
    default = default_id(member)
    others = [other for other in (default, member.db) if other != database]
    member.node.stop()
    mode = folder.stat().st_mode & 0o777
    folder.chmod(0)
    try:
        member.node.start()
        databases, shown = status_of(member)
        named = {row["id"]: row["error"] for row in databases["unavailable"]}
        require(list(named) == [database], f"{label}: /api/status names {named!r}, not only {database}")
        require(f"Database {database} is unavailable" in shown, f"{label}: lastdb status does not name it: {shown!r}")
        # A request to the database gets the cause; a request that names none reaches the default one.
        status, text = read(member, None if database == default else database)
        require(status == 503 and UNAVAILABLE in text, f"{label}: a read answered HTTP {status} {text[:300]}")
        if database == default:
            status, text = native_status(member)
            require(status == 503 and UNAVAILABLE in text, f"{label}: native-status answered HTTP {status} {text[:300]}")
        # The other databases of the node serve.
        served = {}
        for other in others:
            if other == default:
                served[other[:8]] = native_status(member)[0]
            else:
                served[other[:8]] = read(member, other)[0]
        require(all(status == 200 for status in served.values()), f"{label}: the other databases answered {served!r}")
    finally:
        member.node.stop()
        folder.chmod(mode)
        member.node.start()
    databases, _ = status_of(member)
    require(databases["unavailable"] == [], f"{label}: still unavailable after a whole start: {databases!r}")
    wait(f"{member.name} to read the seed record again", lambda: member.row("seed"))
    require(native_status(member)[0] == 200, f"{label}: the default database does not answer after a whole start")
    return {"node": member.name, "database": database[:8], "cause": named[database][:120],
            "request": 503, "others_served": served, "open_after_next_start": True}


def prove_unavailable(pub2, member, wait):
    """11. A database that does not open does not stop the node, whichever database it is."""
    received = member.node.home / "databases" / member.db / "data"
    owned = pub2.node.home / "databases" / pub2.db / "data"
    rows = {
        "received": one_case(member, "a received database", member.db, received, wait),
        "owned, shared": one_case(pub2, "a shared database the node owns", pub2.db, owned, wait),
        "default": one_case(member, "the default database", default_id(member),
                            member.node.home / "databases" / default_id(member) / "data" / "disk-run", wait),
    }
    print("11. a database whose store does not open (expected for each: the node starts, /api/status and "
          "lastdb status name it, a request to it is HTTP 503 with the cause, the others serve, the next "
          "start opens it):", flush=True)
    for label, row in rows.items():
        print(f"  {label:<14} on {row['node']:<12} request {row['request']}, others {row['others_served']}, "
              f"opened by the next start {row['open_after_next_start']}; cause: {row['cause']}", flush=True)
    shapes = {(row["request"], tuple(sorted(set(row["others_served"].values()))), row["open_after_next_start"])
              for row in rows.values()}
    require(len(shapes) == 1, f"the databases did not behave the same: {rows!r}")
    return rows


def prove_table(pub, pub2, member, reader, wait, relay):
    """Steps 10 to 14: the start with 32 received databases, a database that does not open, the status and
    the drain before a stop of every database, the reads of every database, the admin calls and the
    TTL job of every database, and the list and the sharing calls by permission."""
    many = prove_many_received(pub, member, wait, relay)
    unavailable = prove_unavailable(pub2, member, wait)
    status = prove_status(pub, member, wait)
    reads = prove_reads(pub, member, reader, wait, default_id(pub))
    accountless = prove_accountless(pub, wait, relay)
    admin = prove_admin(pub, member, wait, default_id(pub))
    permission = prove_permission(pub, reader, default_id(pub))
    return {"many_received": many, "unavailable": unavailable, "status": status, "reads": reads,
            "admin": admin, "permission": permission, "accountless": accountless}
