"""Status, upload and the drain before a stop, for every database of a node.

One loop runs the turn of every database, and the status of the node holds each one. This step asks
of a shared database what the personal proofs ask of the default one:

- `/api/status` `databases.all` and `lastdb status` list every database of the node;
- `cloud_sync.databases.<id>` of a shared database holds its upload, download, snapshot and cleanup on
  the owner's device, and the snapshot and cleanup at the top of `cloud_sync` are the ones of the default
  database, as before;
- a stop drains every spool: `prepare-stop` on the owner, right after a write to the shared database,
  answers with that database's spool sent, and the same call on a member answers for the received one.
"""
import v1_records as v1
from record_runs import require

SCHEMA = "relayproof/Note"


def status(node):
    return node.node.call("/api/status")[0]["status"]


def listed(node, expected):
    """Every database of `node` is in `databases.all` and in `lastdb status`."""
    import shared_proof_table
    databases, shown = shared_proof_table.status_of(node)
    rows = {row["id"]: row for row in databases["all"]}
    require(expected <= set(rows), f"{node.name}: databases.all holds {sorted(rows)}, not {sorted(expected)}")
    defaults = [row["id"] for row in rows.values() if row["default"]]
    require(len(defaults) == 1, f"{node.name}: {len(defaults)} default databases in databases.all")
    for database in rows:
        require(f"Database {database}" in shown, f"{node.name}: lastdb status does not list {database}: {shown!r}")
    return defaults[0], rows


def drained(node, database, label, whole=True):
    """`prepare-stop` on `node` sends the spool of every database; the answer shows `database`.

    `whole`: every spool must be sent. A member may hold a proposal the relay refuses, which stays."""
    reply = node.node.call("/api/system/prepare-stop", {"upload": True, "deadline_ms": 60_000, "hold_ms": 60_000})[0]
    node.node.call("/api/system/prepare-stop/cancel", method="POST")
    rows = {row["id"]: row for row in reply["databases"]}
    row = rows.get(database) or {}
    require(row.get("state") == "open", f"{label}: prepare-stop does not answer for {database[:8]}: {reply!r}")
    if not whole:
        return row["spool_acked"], row["spool_head"]
    require(reply["detail"] == "uploaded the spool", f"{label}: prepare-stop answered {reply['detail']!r}")
    require(row["spool_acked"] == row["spool_head"],
            f"{label}: the spool of {database[:8]} was not sent before the stop: {row!r}")
    behind = [found for found in rows.values() if found.get("spool_acked") != found.get("spool_head")]
    require(not behind, f"{label}: spools left unsent before the stop: {behind!r}")
    return row["spool_head"]


def prove_status(pub, member, wait):
    """12. Status and the drain before a stop work for a shared database as for the default one."""
    default, rows = listed(pub, {str(pub.db)})
    listed(member, {str(pub.db)})

    def owner_entry():
        entry = status(pub)["cloud_sync"]["databases"].get(str(pub.db)) or {}
        return entry if entry.get("snapshot") and entry.get("cleanup") is not None else None
    entry = wait(f"{pub.name} to show the snapshot and the cleanup of the shared database", owner_entry)
    require(entry["snapshot"].get("snapshot_seq"),
            f"the status of the shared database names no snapshot: {entry!r}")
    require(entry["upload"]["spool_head"] is not None and "last_turn_error" not in entry,
            f"the status of the shared database has no upload position, or a turn error: {entry!r}")
    cloud = status(pub)["cloud_sync"]
    own = cloud["databases"].get(default)
    if own is not None and own.get("snapshot") is not None:
        require(own["snapshot"] == cloud["snapshot"] and own["cleanup"] == cloud["reclaim"],
                "the snapshot and the sweep at the top of cloud_sync are not the default database's")
    received = status(member)["cloud_sync"]["databases"].get(str(pub.db))
    require(received is not None and "upload" in received and "download" in received,
            f"{member.name} shows no status of the received database: {received!r}")

    before = rows[str(pub.db)]["spool_head"]
    item = v1.create_item(SCHEMA, {"hash": "drain"}, {"id": "drain", "note": "before-the-stop"}, database=pub.db)
    code, reply = pub.post("/app/write", {"mutations": [item]})
    require(code == 200, f"the write before the stop: HTTP {code} {reply!r}")
    head = drained(pub, str(pub.db), "the owner")
    require(head > before, f"the write did not reach the spool of the shared database: {before} -> {head}")
    sent, held = drained(member, str(pub.db), "a member", whole=False)
    wait(f"{member.name} to hold the record written before the stop", lambda: member.row("drain"))
    print(f"12. status and stop for every database: {pub.name} lists {len(rows)} databases; the shared database "
          f"shows snapshot {entry['snapshot']['snapshot_seq']} and its sweep; prepare-stop sent its spool "
          f"through {head}; a member's prepare-stop answered for the received database ({sent} of {held} sent)", flush=True)
    return {"databases": len(rows), "snapshot_seq": entry["snapshot"]["snapshot_seq"], "spool_sent_through": head}
