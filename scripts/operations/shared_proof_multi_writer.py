"""Publish and recover member records with real LastDB nodes and a loopback relay."""

import argparse
import os
from pathlib import Path
import signal
from types import SimpleNamespace
from urllib.parse import urlsplit

from shared_database_proof import (
    Member, SCHEMA, cli, converge, definition, dump, enroll_publisher, held, require, wait,
)
from shared_proof_relay import held_entries
from shared_proof_restore import known
from shared_proof_write import plain
import v1_records as v1

FILE_BYTES = b"record file written by an org member"


def applied(result):
    status, reply = result
    require(status == 200 and reply.get("status") == "applied",
            f"direct write: HTTP {status} {reply!r}")


def join(owner, member, role):
    member.db = owner.db
    owner.act(action="grant", database=owner.db, grantee=member.key, role=role)
    member.act(action="accept", link=owner.act(action="share_link", database=owner.db)["link"])
    wait(f"{member.name} to read the owner's seed", lambda: member.row("seed"))


def attached_write(writer):
    file = writer.out / "org-member.txt"
    file.write_bytes(FILE_BYTES)
    item = v1.create_item(SCHEMA, {"hash": "attachment"}, {"id": "attachment", "note": "file"},
                         database=writer.db, file={"path": str(file), "media_type": "text/plain"})
    reply = writer.node.call("/v1/write", {"mutations": [item]})[0]
    require(reply.get("status") == "applied", f"member file write: {reply!r}")


def attached_file(reader):
    folder = reader.out / "read-files"
    folder.mkdir(mode=0o700, exist_ok=True)
    item = v1.point(SCHEMA, {"hash": "attachment"}, database=reader.db, file=True)
    item["file_dir"] = str(folder)
    rows = v1.read_items(reader.node, [item])[0]["records"]
    if rows and (rows[0].get("file") or {}).get("path"):
        return Path(rows[0]["file"]["path"]).read_bytes()
    return None


def race(args, a, b, reader):
    try:
        os.kill(args.relay_pid, signal.SIGSTOP)
        applied(plain(a, "race", "from A", a.db))
        applied(plain(b, "race", "from B", b.db))
    finally:
        os.kill(args.relay_pid, signal.SIGCONT)
    wait("both signed race entries to be visible", lambda:
         len(held_entries(args.relay, a, a.db)[0]) >= 2
         and len(held_entries(args.relay, b, b.db)[0]) >= 1)
    def converged():
        rows = [node.row("race") for node in (a, b, reader)]
        facts = {(held(row["record"]).get("note"), row.get("updated_by")) for row in rows if row}
        return all(rows) and (facts == {("from A", a.key)} or facts == {("from B", b.key)})
    wait("the same conflict winner on both writers and the reader", converged)
    print("Both member writes reached the relay and all replicas agreed on the winner.", flush=True)


def exercise(args, owner, a, b, reader, restored):
    enroll_publisher(owner)
    row = owner.act(action="create", name="organization", multi_writer=True)["database"]
    require(row.get("policy") == "multi_writer", "signed multi-writer birth is missing")
    owner.db = row["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Organization proof ")
    schema.pop("source", None)
    owner.act(action="declare_schema", database=owner.db, schema=schema)
    applied(plain(owner, "seed", "owner", owner.db))
    join(owner, reader, "read")
    join(owner, a, "write")
    owner.node.stop()
    applied(plain(a, "first", "while the owner is offline", a.db))
    wait("the writer's first entry on the relay", lambda:
         any(entry.get("node_key") == a.key and entry.get("stream") == "direct"
             for entry in held_entries(args.relay, a, a.db)[0]))
    converge((reader,), "first", "while the owner is offline", a.key, a.key)
    status, reply = plain(reader, "refused", "read only", reader.db)
    require(status == 403, f"a reader could write: HTTP {status} {reply!r}")
    status, reply = a.post("/v1/x/databases", {
        "action": "declare_schema", "database": a.db, "schema": schema,
    })
    require(status == 403, f"a writer could declare a schema: HTTP {status} {reply!r}")
    print("A member published directly and a reader saw the writer's identity while the owner was offline.")

    owner.node.start()
    join(owner, b, "write")
    owner.node.stop()
    race(args, a, b, reader)

    attached_write(b)
    converge((reader,), "attachment", "file", b.key, b.key)
    owner.node.start()
    converge((owner,), "attachment", "file", b.key, b.key)
    cli(owner, "backup", "snapshot", "--database", owner.db, "--wait")
    snapshot = known(owner)
    require(snapshot and snapshot.get("streams", 0) >= 3, "the snapshot missed member positions")
    cli(owner, "backup", "reclaim", "--database", owner.db, "--wait")
    join(owner, restored, "read")
    owner.node.stop()
    applied(plain(b, "after", "after the snapshot", b.db))
    converge((restored,), "attachment", "file", b.key, b.key)
    converge((restored,), "after", "after the snapshot", b.key, b.key)
    require(attached_file(restored) == FILE_BYTES, "the restored attachment differs")
    restored.node.stop()
    restored.node.start()
    converge((restored,), "after", "after the snapshot", b.key, b.key)
    print("Concurrent writes converged and a fresh member restored the attachment and the post-snapshot write.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("daemon", "cli", "revision", "relay-url", "output"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--relay-pid", required=True, type=int)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or urlsplit(args.relay_url).hostname != "127.0.0.1":
        raise SystemExit("this product operation requires an isolated loopback CI runner")
    args.relay = SimpleNamespace(url=args.relay_url.rstrip("/"), deployed=False)
    nodes = [Member(name, args, Path(args.output)) for name in
             ("publisher-org", "writer-a", "writer-b", "reader", "restored-reader")]
    try:
        for node in nodes:
            node.start()
        exercise(args, *nodes)
    except Exception:
        dump(nodes, {})
        raise
    finally:
        for node in nodes:
            node.node.close()


if __name__ == "__main__":
    main()
