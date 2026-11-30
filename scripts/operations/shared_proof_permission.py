"""The list of databases and the sharing calls go by what this node's key may do.

The list of databases names, for each database, whether a call that names no database reaches it
(`default`) and what `mutation_log::admit` lets this node's key do there now (`may`). A grant call, a
link, a snapshot request and a schema change (`declare_schema`: a schema placed in the database, which
the node signs on its own stream) are served on any database where the key may do them and refused
where it may not, with a reason that names the key. An alternate key is not one of them: it is a
sidecar of this device, never signed and never uploaded, so `PUT /v1/x/alternate-keys` asks no
permission of the database and answers 200 for a key that may only read. One refusal is about data: a link
carries the key that seals the content of the database, and a key that comes from the node seed alone
is not given to another node. This step asks the same calls of a database with no grants (the
default one), of a shared database the node owns and of one it received, and prints them side by side.
"""
import json
import time

from record_runs import definition, require
from shared_proof_admin import call
from shared_proof_reads import ALL as KEY, NAME as KEY_NAME, PATH as KEYS_PATH, SCHEMA as KEYED

ALL = ("read", "write", "propose", "attach_files", "grant", "snapshot", "cleanup")
MAY_NOT_SHARE = "this node's key may not share this database"
KEY_NOT_SHAREABLE = "this database's content key cannot be given to another node yet"
MAY_NOT_SIGN = "this node's key may not sign that entry in this database"
MAY_NOT_SNAPSHOT = "this node's key may not publish a snapshot or sweep the relay storage of this database"
MAY_NOT_CHANGE_SCHEMAS = "this node's key may not change the schemas of this database"
GRANT_MS = 60 * 60 * 1000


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
    elif row["default"]:
        # The key that seals the default database comes from the node seed alone.
        require(status == 409 and KEY_NOT_SHAREABLE in shown, f"{label}: a link answered HTTP {status} {shown[:300]}")
    else:
        require(status == 200 and reply.get("link"), f"{label}: a link answered HTTP {status} {shown[:300]}")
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
    # An alternate key is local to this device. No permission of the database is asked: the same
    # declaration step 12b made is sent again by every key, the one that may only read too.
    keyed, reply = node.post(KEYS_PATH, {"schema": KEYED, "database": database, "keys": {KEY_NAME: KEY}}, method="PUT")
    require(keyed == 200, f"{label}: an alternate-key declaration answered HTTP {keyed} {reply!r}")
    return {"node": node.name, "default": row["default"], "role": row.get("role"), "may": may,
            "grant": granted, "link": linked, "snapshot": snapshot, "declare_schema": declared,
            "alternate_key": keyed}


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
        served = {name: row[name] == 200 for name in ("grant", "snapshot", "declare_schema")}
        expected = {"grant": row["may"]["grant"], "snapshot": row["may"]["snapshot"], "declare_schema": row["may"]["write"]}
        require(served == expected, f"{label}: the calls {served!r} do not follow the permissions {expected!r}")
    status, reply = call(pub, "POST", "/api/backup/snapshot", None, {"database": "0" * 64})
    require(status == 404, f"a snapshot request for a database the node does not hold: HTTP {status} {reply!r}")
    print("14. the list and the sharing calls by permission (expected: each call is served where the list says "
          "this key may and refused with HTTP 403 where it may not; a link of the default database is HTTP 409, "
          "because its content key comes from the node seed alone; an alternate key is local to the device, "
          "asks no permission and is HTTP 200 for every key):", flush=True)
    for label, row in rows.items():
        held = ",".join(name for name in ALL if row["may"][name])
        print(f"  {label:<14} on {row['node']:<12} default {row['default']!s:<5} role {row['role']!s:<5} may [{held}]; "
              f"grant {row['grant']}, link {row['link']}, snapshot {row['snapshot']}, "
              f"schema declaration (declare_schema) {row['declare_schema']}, "
              f"alternate-key declaration {row['alternate_key']}", flush=True)
    return rows
