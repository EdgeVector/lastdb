"""The list of databases and the sharing calls go by what this node's key may do.

The list of databases names, for each database, whether a call that names no database reaches it
(`default`) and what `mutation_log::admit` lets this node's key do there now (`may`). A grant call, a
link, a snapshot request and a schema change (`declare_schema`: a schema placed in the database, which
the node signs on its own stream) are served on any database where the key may do them and refused
where it may not, with a reason that names the key. Every database (including the default database)
follows one sharing rule with no exemptions: what the signed grants let this node's key do there.
Accepting a link for a database this node already owns is refused uniformly with 400
`database selector already in use`. A node keeps no sharing spec. This step asks the same calls of a
database with no grants (the default one), of a shared database the node owns and of one it received,
and prints them side by side.
"""
import base64
import json
import time
import uuid

from record_runs import definition, require
from shared_proof_admin import call

ALL = ("read", "write", "propose", "attach_files", "grant", "snapshot", "cleanup")
MAY_NOT_SHARE = "this node's key may not share this database"
SELECTOR_IN_USE = "database selector already in use"
MAY_NOT_SIGN = "this node's key may not sign that entry in this database"
MAY_NOT_SNAPSHOT = "this node's key may not publish a snapshot or sweep the relay storage of this database"
MAY_NOT_CHANGE_SCHEMAS = "this node's key may not change the schemas of this database"
GRANT_MS = 60 * 60 * 1000


def personal_link_token(database_id):
    """A well-formed open-read token whose database id is `database_id`.

    The payload matches `share_link::Payload` (RFC 8785 bytes, URL-safe body). Accept must
    refuse with selector-in-use when this node already owns `database_id`.
    """
    payload = {
        "content_key": "11" * 32,
        "database": database_id,
        "device_id": "22" * 32,
        "environment": "dev",
        "publisher": "33" * 32,
        "scope": {"account_generation": "0", "account_id": "44" * 16},
        "version": 1,
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    return "lastdb-read-v1." + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def row_of(node, database):
    """The row of `database` in the list of databases of `node`."""
    rows = node.act(action="list")["databases"]
    defaults = [row["id"] for row in rows if row.get("default") is True]
    require(len(defaults) == 1, f"{node.name}: the list names {len(defaults)} default databases: {rows!r}")
    return next(row for row in rows if row["id"] == database)


def refused(node, expect, text, **body):
    """An action `node` is refused: the HTTP status, and the reason in the reply."""
    status, reply = node.post("/v1/x/databases", body)
    shown = json.dumps(reply)
    require(status == expect and text in shown,
            f"{node.name} {body.get('action')}: HTTP {status} {shown[:300]}, expected {expect} with {text!r}")
    return status


def one_case(node, database, label, grantee, schema):
    """What the list says this node may do in `database`, and what each call answers there."""
    row = row_of(node, database)
    may = row.get("may") or {}
    require(sorted(may) == sorted(ALL), f"{label}: the list reports {may!r}")
    until_ms = int(time.time() * 1000) + GRANT_MS
    grant = {"action": "grant", "database": database, "grantee": grantee, "role": "read", "until_ms": until_ms}
    if may["grant"]:
        node.act(**grant)
        members = node.act(action="grants", database=database)["members"]
        require(any(member["nodeKey"] == grantee for member in members),
                f"{label}: the grant is not in the grants of the database: {members!r}")
        granted = 200
    else:
        granted = refused(node, 403, MAY_NOT_SIGN, **grant)
    status, reply = node.post("/v1/x/databases", {"action": "share_link", "database": database})
    shown = json.dumps(reply)
    if not may["grant"]:
        require(status == 403 and MAY_NOT_SHARE in shown, f"{label}: a link answered HTTP {status} {shown[:300]}")
    else:
        require(status == 200 and reply.get("link"), f"{label}: a link answered HTTP {status} {shown[:300]}")
        if row["default"]:
            owner_status, owner_reply = call(node, "POST", "/api/share/link", database)
            require(owner_status == 200 and owner_reply.get("link"),
                    f"{label}: a link on the owner socket answered HTTP {owner_status} {owner_reply!r}")
    linked = status
    status, reply = call(node, "POST", "/api/backup/snapshot", None, {"database": database})
    if may["snapshot"]:
        require(status == 200 and reply.get("nonce"), f"{label}: a snapshot request answered HTTP {status} {reply!r}")
    else:
        require(status == 403 and MAY_NOT_SNAPSHOT in json.dumps(reply),
                f"{label}: a snapshot request answered HTTP {status} {reply!r}")
    snapshot = status
    declare = {"action": "declare_schema", "database": database, "schema": schema}
    if may["write"]:
        node.act(**declare)
        declared = 200
    else:
        declared = refused(node, 403, MAY_NOT_CHANGE_SCHEMAS, **declare)
    return {"node": node.name, "default": row["default"], "role": row.get("role"), "may": may,
            "grant": granted, "link": linked, "snapshot": snapshot, "declare_schema": declared}


def prove_permission(pub, reader, default):
    """14. The list and the sharing calls go by what this node's key may do, whichever database it is."""
    shared = str(pub.db)
    schema = definition("relayproof/Permitted", "Hash", ["id", "note"], description_prefix="Shared proof ")
    schema.pop("source", None)
    cases = {"no grants": (pub, default), "owned, shared": (pub, shared), "received": (reader, shared)}
    rows = {label: one_case(node, database, label, reader.key, schema) for label, (node, database) in cases.items()}
    full = dict.fromkeys(ALL, True)
    require(rows["no grants"]["may"] == full and rows["owned, shared"]["may"] == full,
            f"the node that signed the birth does not hold every permission: {rows!r}")
    require(rows["received"]["may"] == {**dict.fromkeys(ALL, False), "read": True} and rows["received"]["role"] == "read",
            f"a node with a read grant holds more or less than read: {rows['received']!r}")
    require([row["default"] for row in rows.values()] == [True, False, False], f"the default flag: {rows!r}")
    # A call is served or refused by the permission the list reports, and by nothing else.
    for label, row in rows.items():
        served = {name: row[name] == 200 for name in ("grant", "link", "snapshot", "declare_schema")}
        expected = {
            "grant": row["may"]["grant"],
            "link": row["may"]["grant"],
            "snapshot": row["may"]["snapshot"],
            "declare_schema": row["may"]["write"],
        }
        require(served == expected, f"{label}: the calls {served!r} do not follow the permissions {expected!r}")
    status, reply = call(pub, "POST", "/api/backup/snapshot", None, {"database": "0" * 64})
    require(status == 404, f"a snapshot request for a database the node does not hold: HTTP {status} {reply!r}")
    # Each node refuses accept of a link that names a database it already owns (uniformly, default included).
    for node in (pub, reader):
        personal_id = next(row["id"] for row in node.act(action="list")["databases"] if row.get("default"))
        forged = personal_link_token(personal_id)
        status, reply = node.post(
            "/v1/x/databases", {"action": "accept", "link": forged, "name": "already-owned"})
        shown = json.dumps(reply)
        require(status == 400 and SELECTOR_IN_USE in shown,
                f"{node.name} accept of an already-owned database link answered HTTP {status} {shown[:300]}")
    print("14. the list and the sharing calls by permission (expected: each call is served where the list says "
          "this key may and refused with HTTP 403 where it may not, with no default-database exemption; "
          "accept of a link naming an already-owned database is refused with HTTP 400):", flush=True)
    for label, row in rows.items():
        held = ",".join(name for name in ALL if row["may"][name])
        print(f"  {label:<14} on {row['node']:<12} default {row['default']!s:<5} role {row['role']!s:<5} may [{held}]; "
              f"grant {row['grant']}, link {row['link']}, snapshot {row['snapshot']}, "
              f"schema declaration (declare_schema) {row['declare_schema']}", flush=True)
    return rows


def prove_grant_operation(pub, reader, wait):
    """An ordinary grant's retry identity binds one recipient and survives a publisher restart."""
    relay = pub.node.environment["LASTDB_RELAY_URL"]
    pub.node.stop()
    pub.node.environment["LASTDB_RELAY_URL"] = "http://127.0.0.1:9"
    pub.node.start()
    headers = {"Idempotency-Key": str(uuid.uuid4())}
    grant = {"action": "grant", "database": pub.db, "grantee": reader.key, "role": "read",
        "until_ms": int(time.time() * 1000) + GRANT_MS, "period_ms": GRANT_MS + 60000}
    first = pub.act(headers=headers, **grant)
    status = {"action": "publication_status", "database": pub.db,
        "entry_hash": first["entryHash"], "writer_seq": first["writerSeq"]}
    require(pub.act(**status)["status"] == "pending", "an offline grant claimed publication")
    pub.act(expect=404, **{**status, "writer_seq": first["writerSeq"] + 1})
    pub.act(expect=404, **{**status, "entry_hash": "01" * 32})
    require(pub.act(headers=headers, **grant) == first, "grant retry changed its acknowledgement")
    pub.act(expect=409, headers=headers, **{**grant, "grantee": pub.key})
    pub.node.stop()
    pub.node.environment["LASTDB_RELAY_URL"] = relay
    pub.node.start()
    require(pub.act(headers=headers, **grant) == first, "grant retry changed after publisher restart")
    wait("the exact grant's durable relay acknowledgement", lambda: pub.act(**status)["status"] == "published")
    pub.node.stop()
    pub.node.start()
    require(pub.act(**status)["status"] == "published", "grant publication was lost after restart")
    pub.act(expect=409, headers=headers, **{**grant, "role": "submit"})
    print("Grant retry: exact acknowledgement and publication survive restart; changed recipient/role conflicts; offline grant stays pending", flush=True)
    return {"same_ack": True, "restart_same_ack": True, "changed_parameters": 409,
        "offline_publication": "pending", "online_publication": "published", "restart_publication": "published"}
