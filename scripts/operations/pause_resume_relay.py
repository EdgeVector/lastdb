"""What a relay stores, read through its routes, for the pause and resume proof (`pause_resume_proof.py`).

With `--relay-url` the proof runs against a relay whose disk it cannot read: the deployed LastDB Cloud DEV
relay, or a reference relay the workflow started. It then asks the questions `entry_audit disk` answers
on the reference relay's disk through the relay's own routes, signed as a node of the proof:
`log/streams` lists the streams of a writer with their heads, `log/read` returns every stored entry
(a segment item is read as the entries its blob holds), `frame-tool` says what each frame is, and
`entry_audit chain` checks each stream as one hash chain. The answer has the shape of `entry_audit disk`:
`streams`, `not_understood` and `snapshots`.

A frame read back this way is the frame as the relay serves it. Its id is the SHA-256 of those bytes
(`frame-tool`), so an id equal to the one the signer gave the frame it signed shows the relay stored and
served it byte for byte.
"""
from contextlib import contextmanager
import json
import threading

from personal_proof_reconcile import read_stream, run_audit
from personal_proof_trim import relay_post
from record_runs import require

# The fields of a not-understood entry that the parts compare or report. The frame text stays out.
NOT_UNDERSTOOD_FIELDS = ("database_id", "node_key", "device_id", "seq", "label", "hash", "known_label", "needs",
                         "written_by", "frame_bytes")


# Seconds between the reads of `keep_reading`: well inside the read window of a database.
READ_EVERY_SECONDS = 5


@contextmanager
def keep_reading(relay, reads):
    """While the block runs, call each of `reads` (a local read of a node) every few seconds, as an app in use
    reads its database. A node polls a relay that is not on loopback every 30 seconds while its database is
    read, and every 10 minutes once it is not (`log_sync/spawn/retry.rs`); a read wakes it. The proof's waits
    are shorter than that quiet poll, so against such a relay its nodes keep reading. A read that fails (a node
    stopped or restarting) is skipped. Against a relay this script started, nothing is read."""
    if not relay.deployed:
        yield
        return
    stop = threading.Event()

    def run():
        while not stop.wait(READ_EVERY_SECONDS):
            for read in reads:
                try:
                    read()
                except Exception:  # noqa: BLE001 a node may be stopped or restarting; the next round reads again
                    pass
    thread = threading.Thread(target=run, name="keep-reading", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=120)


def watch(relay, database, readers):
    """Name what `audit` reads: the streams of each `(signer, writer key)` in `database`. The signer is a
    device of the proof that may read those streams (the writer itself, or a device of the same key)."""
    relay.watched = (database, list(readers))


def audit(args, relay):
    """What the relay stores of the watched streams, as `entry_audit disk` says it of a relay's disk."""
    database, readers = relay.watched
    streams, not_understood, snapshots = [], [], []
    for device, writer in readers:
        status, answer = relay_post(relay, device, database, writer, "/relay/v5/log/streams",
                                    {"database_id": database, "writer_key": writer})
        require(status == 200, f"log/streams of {writer[:12]} in {database[:12]}: {status} {answer!r}")
        for item in answer["streams"]:
            head = item["head_seq"]
            floor, entries, _inline, _segments = read_stream(relay, device, database, writer, item["device_id"], head)
            checked = run_audit(args.entry_audit, "chain",
                                text=json.dumps({"floor": None, "entries": [entry["frame"] for entry in entries]}))
            problems = list(checked["problems"])
            # `floor` is the boundary the read followed. Entries at or below it were trimmed and are
            # absent. A matching count means the retained suffix is contiguous. A caller that needs a
            # seq at or below this floor fails on the floor (`require_retained`, `snapshot_visible`).
            if len(entries) != head - floor:
                problems.append(f"read {len(entries)} entries above the floor {floor}, the head is {head}")
            if entries and checked["last_hash"] != item.get("head_hash"):
                problems.append(f"the last entry hashes to {checked['last_hash']}, log/streams says {item.get('head_hash')}")
            streams.append({"database_id": database, "node_key": writer, "device_id": item["device_id"],
                            "floor": floor, "first": entries[0]["writer_seq"] if entries else 0, "last": head,
                            "count": len(entries), "kinds": sorted({entry["kind"] for entry in entries}),
                            "problems": problems})
            following = {entry["writer_seq"]: entry for entry in entries}
            for entry in entries:
                if entry["kind"] == "snapshot":
                    snapshots.append({"device_id": item["device_id"], "seq": entry["writer_seq"]})
                if entry["understood"]:
                    continue
                said = {"database_id": entry["database_id"], "node_key": entry["node_key"],
                        "device_id": entry["device_id"], "seq": entry["writer_seq"], "label": entry["label"],
                        "hash": entry["id"], "known_label": entry["known_label"], "needs": entry["needs"],
                        "written_by": entry["written_by"], "frame_bytes": entry["frame_bytes"]}
                after = following.get(entry["writer_seq"] + 1)
                # The id the writer gave this frame when it signed the next entry of its stream.
                said["next_names"] = after["prev_hash"] if after else None
                not_understood.append(said)
    return {"streams": streams, "not_understood": not_understood, "snapshots": snapshots}


def read_back(held, signed_hash, whose):
    """The line that says the relay served the frame the signer signed, byte for byte.

    `held` is a not-understood entry as `audit` read it back from the relay; `signed_hash` is the id
    the signer gave the frame it signed. Both are SHA-256 of the bytes of the frame."""
    require(held["hash"] == signed_hash,
            f"the frame the relay serves at entry {held['seq']} hashes to {held['hash']}; {whose} signed {signed_hash}")
    return (f"the frame the relay serves at entry {held['seq']} ({held['frame_bytes']} bytes, label {held['label']}, "
            f"needs LastDB {held['needs']}, written by LastDB {held['written_by']}) hashes to {held['hash']}, "
            f"the id {whose} gave the frame it signed: the relay stored and served it byte for byte")


def sweep(device, database=None):
    """After a run against a deployed relay: the owner snapshots the database of the run and sweeps, so the
    relay keeps only the newest snapshot and what it names, as the other DEV proofs leave it. A failure is
    printed as a warning: the proof itself has passed or failed by then."""
    from shared_proof_restore import cli
    named = ["--database", database] if database else []
    try:
        snapshot = cli(device, "cloud", "snapshot", *named, "--wait")
        reclaim = cli(device, "cloud", "reclaim", *named, "--wait")
    except Exception as error:  # noqa: BLE001 the proof's own result stands; the leftover is reported
        print(f"::warning::{device.name}: the sweep of the deployed relay after the proof failed: {error}", flush=True)
        return
    print(f"{device.name} swept the deployed relay after the proof: snapshot {json.dumps(snapshot)[:300]}; "
          f"sweep {json.dumps(reclaim)[:300]}", flush=True)
