"""Publish and recover member records with real LastDB nodes and a loopback relay."""

import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import signal
import time
from types import SimpleNamespace
from urllib.parse import urlsplit


from frame_tool import change_signature, sign_data, view
from personal_proof_trim import relay_post
from shared_database_proof import (
    Member, SCHEMA, cli, converge, definition, dump, enroll_publisher, held, require, wait,
)
from shared_proof_relay import held_entries, signer
from shared_proof_restore import known
from shared_proof_write import plain
import v1_records as v1

FILE_BYTES = b"record file written by an org member"
SHORT_PERIOD_MS = 10_000


def now_ms():
    return int(time.time() * 1000)


def member_grant(owner, key):
    rows = owner.act(action="grants", database=owner.db).get("members") or []
    return next((row for row in rows if row.get("signer") == key), None)


def applied(result):
    status, reply = result
    require(status == 200 and reply.get("status") == "applied",
            f"direct write: HTTP {status} {reply!r}")


def join(owner, member, role, **grant_extra):
    member.db = owner.db
    granted = owner.act(action="grant", database=owner.db, grantee=member.key, role=role, **grant_extra)
    member.act(action="accept", link=owner.act(action="share_link", database=owner.db)["link"])
    wait(f"{member.name} to read the owner's seed", lambda: member.row("seed"))
    return granted


def attached_write(writer):
    file = writer.out / "org-member.txt"
    file.write_bytes(FILE_BYTES)
    item = v1.create_item(SCHEMA, {"hash": "attachment"}, {"id": "attachment", "note": "file"},
                         database=writer.db, file={"path": str(file), "media_type": "text/plain"})
    reply = writer.node.call("/app/write", v1.contract.write_request([item]))[0]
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


def post_snapshot_and_offline_restart(args, b, reader, restored, joined_writer):
    """Prove post-snapshot Write member join + direct write, and offline restart + direct write."""
    applied(plain(joined_writer, "post-snap", "from post-snapshot writer", joined_writer.db))
    converge((b, reader, restored), "post-snap", "from post-snapshot writer",
             joined_writer.key, joined_writer.key)
    converge((joined_writer,), "after", "after the snapshot", b.key, b.key)
    joined_writer.node.stop()
    try:
        os.kill(args.relay_pid, signal.SIGSTOP)
        joined_writer.node.start()
        applied(plain(joined_writer, "offline-restart", "written offline after restart", joined_writer.db))
    finally:
        os.kill(args.relay_pid, signal.SIGCONT)
    converge((b, reader, restored), "offline-restart", "written offline after restart",
             joined_writer.key, joined_writer.key)
    entries = wait("joined writer's direct entries on the relay", lambda: (
        found if len(found := held_entries(args.relay, joined_writer, joined_writer.db)[0]) >= 2 else None
    ))
    require(all(entry.get("data_stream") == "direct" for entry in entries),
            f"offline-restarted writer emitted non-direct entries: {entries!r}")
    print("A post-snapshot Write member published directly before and after an offline restart.", flush=True)


def bad_sig_and_expiry(args, owner, a, b, reader, restored, joined_writer, expiring):
    """Prove a relay stores no frame whose signature does not verify, owner grant renewal, and remove_member expiry."""
    join(owner, expiring, "write", period_ms=SHORT_PERIOD_MS, renew_until_ms=now_ms() + 3_600_000)
    applied(plain(expiring, "expiring-before", "before expiry", expiring.db))
    converge((owner, reader, restored), "expiring-before", "before expiry", expiring.key, expiring.key)

    applied(plain(a, "before-bad-sig", "honest before bad sig", a.db))
    wait("a's data entry on the relay", lambda: [
        entry for entry in held_entries(args.relay, a, a.db)[0] if entry.get("kind") == "data"
    ])
    # An entry is its frame, and a relay verifies a frame as it receives it: a frame of A on a new
    # stream, with one bit of its signature changed, is refused and no stream starts.
    bad_device = secrets.token_hex(32)
    key = (a.node.home / "identity.key").read_bytes()
    honest = sign_data(key, a.db, bad_device, 1, "0" * 64, now_ms(), [], secrets.token_bytes(64))
    base_signer = signer(a, a.db)
    bad_signer = SimpleNamespace(
        name=base_signer.name, node=base_signer.node, database=base_signer.database,
        device_id=lambda: bad_device,
    )
    status, answer = relay_post(
        args.relay, bad_signer, a.db, a.key, "/relay/v5/log/append",
        {"database_id": a.db, "entries": [change_signature(honest)]},
    )
    require(status == 400, f"a frame with a bad signature was not refused: HTTP {status} {answer!r}")
    status, answer = relay_post(
        args.relay, bad_signer, a.db, a.key, "/relay/v5/log/streams",
        {"database_id": a.db, "signer": a.key},
    )
    require(status == 200 and bad_device not in {item["stream"] for item in answer["streams"]},
            f"the relay started a stream from a frame with a bad signature: HTTP {status} {answer!r}")

    applied(plain(b, "after-bad-sig", "honest B after bad sig", b.db))
    applied(plain(a, "honest-a-after-bad-sig", "honest A device after bad sig", a.db))
    all_nodes = (owner, a, b, reader, restored, joined_writer, expiring)
    converge(all_nodes, "after-bad-sig", "honest B after bad sig", b.key, b.key)
    converge(all_nodes, "honest-a-after-bad-sig", "honest A device after bad sig", a.key, a.key)

    grant = member_grant(owner, expiring.key)
    require(grant is not None and grant.get("role") == "write", f"expiring grant missing: {grant!r}")
    after_bad_end = grant["until_ms"]
    wait("owner to renew expiring's grant", lambda: (
        (row := member_grant(owner, expiring.key)) is not None
        and row.get("role") == "write"
        and row["until_ms"] > after_bad_end
    ), seconds=45)
    print("The relay refused a member frame with a bad signature and stored nothing of it; honest writes and "
          "owner renewals continued.", flush=True)

    removed = owner.act(action="remove_member", database=owner.db, grantee=expiring.key)
    end = removed["until_ms"]
    require(removed.get("renew_until_ms", end + 1) <= now_ms(), f"remove_member reply: {removed!r}")
    wait("expiring to leave the owner's grants",
         lambda: member_grant(owner, expiring.key) is None, seconds=45)
    remaining_s = (end - now_ms()) / 1000.0
    if remaining_s > 0:
        time.sleep(remaining_s + 0.5)
    status, reply = plain(expiring, "expiring-after", "after expiry", expiring.db)
    require(status == 403, f"expired member could write: HTTP {status} {reply!r}")
    require(expiring.row("expiring-after") is None, "rejected post-expiry write appeared locally")
    converge((owner, reader, restored, expiring), "expiring-before", "before expiry",
             expiring.key, expiring.key)
    applied(plain(b, "after-removal", "after expiring removed", b.db))
    converge((owner, reader, restored), "after-removal", "after expiring removed", b.key, b.key)
    print("remove_member ended the grant; post-expiry write returned 403 and historical entries stayed readable.",
          flush=True)


def sign_deferred_missing_schema_entry(owner, member, device_hex, seen_heads, time_ms):
    """Sign a direct data frame that targets an undeclared schema (it waits for its schema).
    Returns the frame and its entry id."""
    link = owner.act(action="share_link", database=owner.db)["link"]
    prefix = "lastdb-read-v2."
    require(link.startswith(prefix), f"unexpected share link prefix: {link!r}")
    token = link[len(prefix):]
    read_key = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))["content_key"]
    plain_body = json.dumps({
        "version": 1,
        "mutation_id": "deferred-missing-schema-1",
        "kind": "record",
        "schema": "relayproof/UndeclaredDeferred",
        "action": "create",
        "key": {"hash": "deferred-1"},
        "fields": {"id": "deferred-1", "note": "missing schema"},
    }, separators=(",", ":"))
    # The program seals the content, bound to the place of the entry, and signs the frame.
    key = (member.node.home / "identity.key").read_bytes()
    frame = sign_data(key, member.db, device_hex, 1, "0" * 64, time_ms, seen_heads,
                      plain=plain_body, read_key=read_key, nonce=secrets.token_bytes(12))
    return frame, view(frame)["id"]


def deferred_bad_sig_reclaim(args, owner, a, b, reader, restored):
    """Prove a member stream whose first entry waits for its schema does not block Owner sync or reclaim,
    and that the relay refuses the entry after it when its signature does not verify."""
    base_signer = signer(a, a.db)
    own_device = base_signer.device_id()
    a_entries = wait("a's direct data entry on the relay", lambda: [
        entry for entry in held_entries(args.relay, a, a.db)[0]
        if entry.get("kind") == "data"
        and entry.get("data_stream") == "direct"
        and entry.get("stream") == own_device
        and entry.get("seen")
    ])
    template = a_entries[-1]
    deferred_device = secrets.token_hex(32)
    time_ms = max(int(template["time_ms"]), now_ms())
    seq1, entry1_hash = sign_deferred_missing_schema_entry(
        owner, a, deferred_device, template["seen"], time_ms,
    )
    key = (a.node.home / "identity.key").read_bytes()
    bad_seq2 = change_signature(sign_data(
        key, a.db, deferred_device, 2, entry1_hash, time_ms + 1, template["seen"], secrets.token_bytes(64),
    ))
    deferred_signer = SimpleNamespace(
        name=base_signer.name, node=base_signer.node, database=base_signer.database,
        device_id=lambda: deferred_device,
    )
    status, answer = relay_post(
        args.relay, deferred_signer, a.db, a.key, "/relay/v5/log/append",
        {"database_id": a.db, "entries": [seq1]},
    )
    require(status == 200 and answer.get("stored") == 1,
            f"append the entry that waits for its schema: HTTP {status} {answer!r}")
    status, answer = relay_post(
        args.relay, deferred_signer, a.db, a.key, "/relay/v5/log/append",
        {"database_id": a.db, "entries": [bad_seq2]},
    )
    require(status == 400, f"a frame with a bad signature was not refused: HTTP {status} {answer!r}")
    applied(plain(b, "after-deferred-bad-sig", "honest B after deferred bad sig", b.db))
    converge((owner, a, b, reader, restored), "after-deferred-bad-sig",
             "honest B after deferred bad sig", b.key, b.key)
    cli(owner, "cloud", "sweep", "--database", owner.db, "--wait")
    status_doc = owner.node.call("/api/status")[0]["status"]
    db_sync = (status_doc.get("cloud_sync") or {}).get("databases", {}).get(owner.db, {})
    require(not db_sync.get("last_turn_error"), f"owner sync turn errored after reclaim: {db_sync!r}")
    print("A member stream whose first entry waits for its schema did not block Owner sync or reclaim; "
          "the relay refused the entry after it, whose signature did not verify.", flush=True)


def exercise(args, owner, a, b, reader, restored, joined_writer, expiring):
    enroll_publisher(owner)
    row = owner.act(action="create", name="organization")["database"]
    require("policy" not in row, "birth policy must stay retired")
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
         any(entry.get("signer") == a.key and entry.get("data_stream") == "direct"
             for entry in held_entries(args.relay, a, a.db)[0]))
    converge((reader,), "first", "while the owner is offline", a.key, a.key)
    status, reply = plain(reader, "refused", "read only", reader.db)
    require(status == 403, f"a reader could write: HTTP {status} {reply!r}")
    status, reply = a.post("/app/x/databases", {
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
    cli(owner, "cloud", "snapshot", "--database", owner.db, "--wait")
    snapshot = known(owner)
    require(snapshot and snapshot.get("streams", 0) >= 3, "the snapshot missed member positions")
    cli(owner, "cloud", "sweep", "--database", owner.db, "--wait")
    join(owner, restored, "read")
    join(owner, joined_writer, "write")
    owner.node.stop()
    applied(plain(b, "after", "after the snapshot", b.db))
    converge((restored,), "attachment", "file", b.key, b.key)
    converge((restored,), "after", "after the snapshot", b.key, b.key)
    require(attached_file(restored) == FILE_BYTES, "the restored attachment differs")
    restored.node.stop()
    restored.node.start()
    converge((restored,), "after", "after the snapshot", b.key, b.key)
    print("Concurrent writes converged and a fresh member restored the attachment and the post-snapshot write.")

    post_snapshot_and_offline_restart(args, b, reader, restored, joined_writer)
    owner.node.start()
    converge((owner,), "offline-restart", "written offline after restart",
             joined_writer.key, joined_writer.key)
    bad_sig_and_expiry(args, owner, a, b, reader, restored, joined_writer, expiring)
    deferred_bad_sig_reclaim(args, owner, a, b, reader, restored)
    prove_hosted_segment_file_split(args, b, reader)


def prove_hosted_segment_file_split(args, writer, reader):
    """When hosted log-put is active, a batch referencing > 46 distinct files splits into >= 2 segments."""
    if os.environ.get("LASTDB_HOSTED_LOG_PUT") != "1":
        return
    before_segments = set(held_entries(args.relay, writer, writer.db)[1])
    split_dir = writer.out / "split-files"
    split_dir.mkdir(exist_ok=True)
    count = 47
    try:
        os.kill(args.relay_pid, signal.SIGSTOP)
        for index in range(count):
            file = split_dir / f"f-{index:02d}.txt"
            file.write_bytes(f"hosted-segment-split-file-{index:02d}".encode())
            key = f"split-{index:02d}"
            item = v1.create_item(
                SCHEMA, {"hash": key}, {"id": key, "note": f"split-{index:02d}"},
                database=writer.db, file={"path": str(file), "media_type": "text/plain"},
            )
            reply = writer.node.call("/app/write", v1.contract.write_request([item]))[0]
            require(reply.get("status") == "applied", f"split file write {index}: {reply!r}")
    finally:
        os.kill(args.relay_pid, signal.SIGCONT)
    converge((reader,), f"split-{count - 1:02d}", f"split-{count - 1:02d}", writer.key, writer.key)
    after_segments = set(held_entries(args.relay, writer, writer.db)[1])
    added_segments = after_segments - before_segments
    require(len(added_segments) >= 2,
            f"expected >= 2 segments for {count} distinct files (> MAX_SEGMENT_FILE_REFS=46), got {len(added_segments)}")
    print(f"A {count}-file member batch split into {len(added_segments)} hosted segments and converged on reader.",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("daemon", "cli", "revision", "relay-url", "output"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--version-marker", help="expected /api/version marker of a published binary")
    parser.add_argument("--relay-pid", required=True, type=int)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or urlsplit(args.relay_url).hostname != "127.0.0.1":
        raise SystemExit("this product operation requires an isolated loopback CI runner")
    args.relay = SimpleNamespace(url=args.relay_url.rstrip("/"), deployed=False)
    nodes = [Member(name, args, Path(args.output)) for name in (
        "owner-org", "writer-a", "writer-b", "reader", "restored-reader",
        "joined-writer", "expiring-writer",
    )]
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
