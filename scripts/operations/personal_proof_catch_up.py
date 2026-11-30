"""Steps 16b and 16c of the personal database proof: a device behind what the relay kept catches up in place.

After a snapshot the relay drops the entries the snapshot covers. A device that needs them reads behind
(HTTP 410). It takes the newest snapshot in place of its store when its node starts, before it serves, and
keeps its own stream: the same home, the same device id, and the write it had not sent.

- 16b, stopped and behind: C stopped before the positions. It starts offline, makes one write that stays
  unsent, and stops. Then it starts with the relay: it installs the snapshot, opens its store again
  to move it in (no restart), holds what A holds and its own write, and sends that write as the next entry of its stream.
- 16c, running and behind: B runs behind a gate. While B cannot read, A snapshots and sweeps, and B
  then sends one write: the relay holds it after the position the snapshot has of B's stream. B makes one
  more write that stays unsent, and gets the relay back. Its turn reads behind, and the node restarts
  itself: the same process id, the same device id. The start reads B's own entry back from the relay
  and applies the unsent one before the node serves, so the first read holds both.
- 16d, the relay goes away after the snapshot is installed (`personal_proof_cut_off.py`).
"""
import time

from personal_proof_gate import Gate
from personal_proof_lookups import declare, ready_at_once
from personal_proof_nodes import ALPHA, MARK, converged, create, expect, wait
from personal_proof_status import swept
from proof_catch_up_trail import position, side_by_side, trail
from record_runs import require

# A relay address nothing listens on: a device that starts with it is offline.
NO_RELAY = "http://127.0.0.1:9"
RESTARTING = "lastdbd: restarting in place"
SERVING = "lastdbd serving the owner socket"
BEHIND = "behind history that the relay dropped after a snapshot"


def log_count(device, text):
    return (device.node.output / "node.log").read_text(errors="replace").count(text)


def stream_head(relay, database, device_id):
    """The last entry of a device stream that the relay holds or dropped after a snapshot."""
    return max([relay.stream_floor(database, device_id), *relay.stream_entries(database, device_id)])


def mark_of(device, database):
    path = device.node.home / "log-sync" / database / "restore-pending"
    return path.read_text()[:300] if path.is_file() else None


def stopped_and_behind(c, relay, a, state):
    """16b. C, stopped before the positions, holds one unsent write and catches up when it starts."""
    database, device = a.database, c.device_id()
    head = stream_head(relay, database, device)
    c.node.environment["LASTDB_RELAY_URL"] = NO_RELAY
    c.start()
    behind = wait("C to read its home", c.snapshot)
    require(behind != state, "C is not behind: the proof did not make a device that needs dropped entries")
    c.write([create(ALPHA, "from-c", "unsent-while-behind")])
    expect(state, ALPHA, "from-c", "unsent-while-behind")
    spool = c.spool_state()
    require(spool["head"] == spool["acked"] + 1, f"C does not hold exactly one unsent write: {spool!r}")
    declare(c)
    c.stop()
    require(stream_head(relay, database, device) == head, "C's unsent write reached the relay early")
    c.node.environment["LASTDB_RELAY_URL"] = relay.url
    restarts, log = log_count(c, RESTARTING), c.node.output / "node.log"
    at = position(log)
    c.start()
    lookups = ready_at_once(c)
    caught_up = side_by_side("stopped", {"personal (device C)": trail(log, at, database)})
    require(log_count(c, RESTARTING) == restarts,
            f"C restarted in place {log_count(c, RESTARTING) - restarts} times in a start, expected none")
    require(mark_of(c, database) is None, f"C's catch-up mark is still there: {mark_of(c, database)!r}")
    require(c.device_id() == device, "C has another device id")
    wait("C to hold what A holds and A to hold C's unsent write", lambda: converged((a, c), state))
    wait("C to upload", c.synced_up)
    require(BEHIND not in str(c.sync_status()), "C is still told it is behind")
    require(stream_head(relay, database, device) == head + 1,
            f"C's stream is at {stream_head(relay, database, device)}, expected {head + 1}")
    c.write([create(ALPHA, "from-c-next", "after-catch-up")])
    expect(state, ALPHA, "from-c-next", "after-catch-up")
    wait("A to hold C's next write", lambda: converged((a, c), state))
    wait("C to upload", c.synced_up)
    require(stream_head(relay, database, device) == head + 2,
            f"C's stream is at {stream_head(relay, database, device)}, expected {head + 2}")
    c.stop()
    print(f"16b. C, stopped before the positions with one unsent write, caught up in place when it started: the "
          f"same device id, its stream on the relay at {head}, then {head + 1} with the unsent write, then "
          f"{head + 2}; it equals A. Its declared alternate key was ready when it served: {lookups}", flush=True)
    return {"stream_before": head, "stream_after_unsent": head + 1, "stream_after_next": head + 2,
            "catch_up": caught_up, "lookups": lookups}


def record_key(key):
    """The key of the record that `create(ALPHA, key, ...)` writes, as `Device.snapshot` names it."""
    return (ALPHA, f"{MARK}-key-{key}")


def pushed_behind(relay, a, b, state, gate, tag):
    """B, running behind `gate`, falls behind with one entry on the relay after the snapshot's position, and one unsent.

    The gate refuses every read of entries, so B does not read what A writes and does not learn that
    it is behind; it still lists the streams and sends. A writes, snapshots and sweeps: the snapshot
    holds B's stream through `head`. B then writes, and the relay takes the entry `head + 1`. Then the
    gate shuts, and B's next write stays unsent. Returns `head`, A's snapshot report and the keys of
    A's record and B's two records.
    """
    database, device = a.database, b.device_id()
    gate.refused = ("/log/read",)
    time.sleep(3)
    head, restarts = stream_head(relay, database, device), log_count(b, RESTARTING)
    names = {"snapshot": f"while-b-away-{tag}", "sent": f"from-b-sent-{tag}", "unsent": f"from-b-unsent-{tag}"}
    a.write([create(ALPHA, names["snapshot"], "in-the-snapshot")])
    expect(state, ALPHA, names["snapshot"], "in-the-snapshot")
    wait("A to upload", a.synced_up)
    report = a.snapshot_now()
    swept(a, report["snapshot_seq"], seconds=300)
    require(relay.stream_floor(database, device) <= head and stream_head(relay, database, device) == head,
            f"the snapshot does not hold B's stream through {head}: the relay dropped it through "
            f"{relay.stream_floor(database, device)}")
    b.write([create(ALPHA, names["sent"], "sent-after-the-snapshot")])
    expect(state, ALPHA, names["sent"], "sent-after-the-snapshot")
    wait("the relay to hold B's write while B cannot read",
         lambda: stream_head(relay, database, device) == head + 1)
    gate.open = False
    time.sleep(3)
    b.write([create(ALPHA, names["unsent"], "unsent-while-cut-off")])
    expect(state, ALPHA, names["unsent"], "unsent-while-cut-off")
    require(stream_head(relay, database, device) == head + 1, "B's unsent write reached the relay while the gate was shut")
    require(head + 1 in relay.stream_entries(database, device), f"the relay does not hold entry {head + 1} of B's stream")
    require(log_count(b, RESTARTING) == restarts and mark_of(b, database) is None,
            f"B found out that it is behind while it could not read: {mark_of(b, database)!r}")
    return head, report, {name: record_key(key) for name, key in names.items()}


def running_and_behind(relay, a, b, state):
    """16c. B, running, behind, with one entry on the relay after the snapshot and one unsent, restarts itself and catches up."""
    database, device = a.database, b.device_id()
    gate = Gate(relay.url)
    b.point_at(gate.url)
    a.write([create(ALPHA, "through-gate", "one")])
    expect(state, ALPHA, "through-gate", "one")
    wait("B to sync through the gate", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    head, report, keys = pushed_behind(relay, a, b, state, gate, "c")
    pid, served, restarts = b.node.process.pid, log_count(b, SERVING), log_count(b, RESTARTING)
    log = b.node.output / "node.log"
    at = position(log)
    gate.refused = ()
    gate.open = True
    wait("B to restart itself and serve again", lambda: log_count(b, SERVING) > served, seconds=300)
    require(b.node.process.poll() is None and b.node.process.pid == pid, "B is not the process it was")
    require(log_count(b, RESTARTING) == restarts + 1,
            f"B restarted in place {log_count(b, RESTARTING) - restarts} times, expected once (when it read behind)")
    # The relay answered all through the start, so the node did not serve before it held its own entries:
    # the one the relay holds after the snapshot's position, and the unsent one.
    first = wait("B to answer its first read", lambda: quiet(b.snapshot))
    own = {name: first.get(keys[name]) == state[keys[name]] for name in ("snapshot", "sent", "unsent")}
    require(all(own.values()), f"B served before its store held the snapshot and its own writes: {own!r}")
    head += 1
    wait("B to hold what A holds and A to hold B's unsent write", lambda: quiet(lambda: converged((a, b), state)))
    require(mark_of(b, database) is None, f"B's catch-up mark is still there: {mark_of(b, database)!r}")
    caught_up = side_by_side("running", {"personal (device B)": trail(log, at, database)})
    require(b.device_id() == device, "B has another device id")
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 1,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 1}")
    again = after_the_second_open(relay, a, b, state, report["snapshot_seq"], pid, head + 1)
    b.point_at(relay.url)
    b.write([create(ALPHA, "from-b-next", "after-catch-up")])
    expect(state, ALPHA, "from-b-next", "after-catch-up")
    wait("A to hold B's next write", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 3,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 3}")
    print(f"16c. B, running, read behind after snapshot {report['snapshot_seq']}, which holds its stream through "
          f"{head - 1}, while the relay held it through {head}. It restarted itself in place (pid {pid} kept), read "
          f"its entry {head} back from the relay and applied its unsent one before it served: the first read held "
          f"both ({own!r}). Its stream on the relay: {head}, then {head + 1} with the unsent write, {head + 2} with "
          f"the write after its own snapshot, then {head + 3}; it equals A", flush=True)
    return {"snapshot_seq": report["snapshot_seq"], "pid": pid, "snapshot_holds_own_through": head - 1,
            "relay_held_own_through": head, "first_read_held": own, "stream_before": head,
            "stream_after_unsent": head + 1, "stream_after_next": head + 3, "catch_up": caught_up,
            "after_the_second_open": again}


def after_the_second_open(relay, a, b, state, seq, pid, head):
    """16c, after it. The node that opened its stores twice in one start goes on as any node does.

    B caught up in a start that closed every store and opened them again in the same process, and it was
    not restarted since. It takes the snapshot of the database and sweeps the relay, which uses the node's
    one snapshot lane, its guard for cloud work and its sweep counters. The turns after it run: A holds
    what B writes next, B holds what A writes next, and neither falls behind.
    """
    served = {device.name: log_count(device, SERVING) for device in (a, b)}
    taken = b.snapshot_now()
    require(taken["snapshot_seq"] > seq, f"B did not publish the next snapshot after {seq}: {taken!r}")
    reclaim = swept(b, taken["snapshot_seq"], seconds=300)
    b.write([create(ALPHA, "from-b-after-its-snapshot", "one")])
    expect(state, ALPHA, "from-b-after-its-snapshot", "one")
    a.write([create(ALPHA, "from-a-after-b-snapshot", "one")])
    expect(state, ALPHA, "from-a-after-b-snapshot", "one")
    wait("A and B to hold what both wrote after B's snapshot", lambda: converged((a, b), state))
    wait("A and B to upload", lambda: a.synced_up() and b.synced_up())
    require(stream_head(relay, a.database, b.device_id()) == head + 1,
            f"B's stream is at {stream_head(relay, a.database, b.device_id())}, expected {head + 1}")
    require(b.node.process.poll() is None and b.node.process.pid == pid, "B is not the process it was")
    require({device.name: log_count(device, SERVING) for device in (a, b)} == served,
            f"a node started again after B's snapshot: {served!r}")
    for device in (a, b):
        require(BEHIND not in str(device.sync_status()), f"{device.name} is told it is behind after B's snapshot")
    print(f"16c. after the second open in one process: B published snapshot {taken['snapshot_seq']} and swept the "
          f"relay; A and B hold what both wrote next, and neither started again", flush=True)
    return {"snapshot_seq": taken["snapshot_seq"], "dropped_files": reclaim.get("dropped_files")}


def quiet(probe):
    """`probe()`, or False while the node's socket is away."""
    try:
        return probe()
    except Exception:  # noqa: BLE001 the node restarts in place: its socket is away for that long
        return False
