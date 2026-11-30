"""Step 16d of the personal database proof: the relay goes away after a behind device installed the snapshot.

A start does not serve a database before its store holds what this device wrote, while the relay
answers (16c). When the relay cannot be reached, the node serves the store it has and says so. B is
behind as in 16c: the relay holds one entry of B after the position the snapshot has of B's stream, and
B holds one unsent write. This time the relay goes away the moment B's start has installed the snapshot
and kept its own stream (the node prints `replacing`), so B cannot read its own entry back.

- B serves: the store is the snapshot. The two writes B made are not in it, and
  `cloud_sync.databases.<id>.catch_up` of `/api/status` says `applying`, the entry B signed last, the
  relay's answer, and `relay_reached: false`. The mark is still there.
- B takes a write while it waits, and reads it.
- The relay comes back. The next turn reads B's entry back and applies the unsent one: B holds every
  write, the status and the mark are gone, B equals A, and its stream goes on with the next numbers.
"""
import time

from personal_proof_catch_up import (
    RESTARTING, SERVING, log_count, mark_of, pushed_behind, quiet, record_key, stream_head)
from personal_proof_gate import Gate
from personal_proof_nodes import ALPHA, converged, create, expect, wait
from proof_catch_up_trail import position, replacing, said, side_by_side, trail
from record_runs import require


def catch_up_status(device, database):
    """`cloud_sync.databases.<database>.catch_up` of /api/status, or None."""
    sync = device.sync_status()
    return ((sync.get("databases") or {}).get(database) or {}).get("catch_up") if isinstance(sync, dict) else None


def cut_off_while_applying(relay, a, b, state):
    """16d. B loses the relay after it installed the snapshot: it serves, says so, and catches up when the relay is back."""
    database, device = a.database, b.device_id()
    gate = Gate(relay.url)
    b.point_at(gate.url)
    wait("B to sync through the gate", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    head, report, keys = pushed_behind(relay, a, b, state, gate, "d")
    pid, served, restarts = b.node.process.pid, log_count(b, SERVING), log_count(b, RESTARTING)
    log = b.node.output / "node.log"
    at = position(log)
    gate.shut_when = lambda: said(log, at, replacing(database))
    gate.refused = ()
    gate.open = True
    wait("B to restart itself and serve again", lambda: log_count(b, SERVING) > served, seconds=300)
    require(not gate.open, "the relay did not go away when B had installed the snapshot")
    require(b.node.process.poll() is None and b.node.process.pid == pid, "B is not the process it was")
    require(log_count(b, RESTARTING) == restarts + 1,
            f"B restarted in place {log_count(b, RESTARTING) - restarts} times, expected once (when it read behind)")
    first = wait("B to answer its first read", lambda: quiet(b.snapshot))
    held = {name: first.get(keys[name]) == state[keys[name]] for name in keys}
    require(held == {"snapshot": True, "sent": False, "unsent": False},
            f"B, cut off after it installed the snapshot, does not serve the snapshot without its own writes: {held!r}")
    status = wait("B's status to say why its catch-up waits",
                  lambda: quiet(lambda: (catch_up_status(b, database) or {}).get("cause") and catch_up_status(b, database)))
    require(status.get("phase") == "applying" and status.get("relay_reached") is False
            and status.get("own_through") == head + 2 and "HTTP 503" in status["cause"],
            f"B's status does not say that it serves without its own writes because the relay is away: {status!r}")
    require('"phase":"applying"' in str(mark_of(b, database)), f"B's mark: {mark_of(b, database)!r}")
    # A turn that could not read when the relay came back may have sent the unsent write before the
    # node learned that it is behind. Nothing is sent from here on. The node serves: it takes a write and reads it.
    during = stream_head(relay, database, device)
    require(during in (head + 1, head + 2), f"B's stream on the relay is at {during}, expected {head + 1} or {head + 2}")
    b.write([create(ALPHA, "from-b-while-applying", "written-while-the-relay-is-away")])
    expect(state, ALPHA, "from-b-while-applying", "written-while-the-relay-is-away")
    now = b.snapshot()
    key = record_key("from-b-while-applying")
    require(now.get(key) == state[key], "B does not hold the write it took while it waited for the relay")
    time.sleep(5)
    require(stream_head(relay, database, device) == during, "an entry of B reached the relay while the gate was shut")

    gate.open = True
    wait("B to hold what A holds and A to hold B's writes", lambda: quiet(lambda: converged((a, b), state)))
    require(mark_of(b, database) is None, f"B's catch-up mark is still there: {mark_of(b, database)!r}")
    require(catch_up_status(b, database) is None, f"B's status still names a catch-up: {catch_up_status(b, database)!r}")
    caught_up = side_by_side("cut_off", {"personal (device B)": trail(log, at, database)})
    require(log_count(b, RESTARTING) == restarts + 1 and log_count(b, SERVING) == served + 1,
            "B started again after the relay came back")
    require(b.device_id() == device, "B has another device id")
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 3,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 3}")
    b.point_at(relay.url)
    b.write([create(ALPHA, "from-b-after-the-cut", "after-catch-up")])
    expect(state, ALPHA, "from-b-after-the-cut", "after-catch-up")
    wait("A to hold B's next write", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 4,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 4}")
    print(f"16d. B lost the relay after it installed snapshot {report['snapshot_seq']} (its stream through {head} in "
          f"the snapshot, through {during} on the relay, signed through {head + 2}). It served the snapshot without its two "
          f"writes ({held!r}) and said so: {status!r}. It took a write meanwhile. When the relay came back, a turn "
          f"read back and applied its entries through {head + 2}: it equals A, and its stream went on to {head + 4}",
          flush=True)
    return {"snapshot_seq": report["snapshot_seq"], "snapshot_holds_own_through": head,
            "relay_held_own_through": during, "served_without": held, "status": status,
            "stream_after": head + 4, "catch_up": caught_up}
