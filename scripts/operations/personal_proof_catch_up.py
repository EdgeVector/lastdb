"""Steps 16b and 16c of the personal database proof: a device behind what the relay kept catches up in place.

After a snapshot the relay drops the entries the snapshot covers. A device that needs them reads behind
(HTTP 410). It takes the newest snapshot in place of its store when its node starts, before it serves, and
keeps its own stream: the same home, the same device id, and the write it had not sent.

- 16b, stopped and behind: C stopped before the positions. It starts offline, makes one write that stays
  unsent, and stops. Then it starts with the relay: it installs the snapshot, restarts in place once to
  move it in, holds what A holds and its own write, and sends that write as the next entry of its stream.
- 16c, running and behind: B runs behind a gate that cuts it off from the relay, makes one write that
  stays unsent, and gets the relay back after A's next snapshot and sweep. Its turn reads behind, and the
  node restarts itself: the same process id, the same device id, the unsent write arrives.
"""
import time

from personal_proof_gate import Gate
from personal_proof_lookups import declare, ready_at_once
from personal_proof_nodes import ALPHA, converged, create, expect, wait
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
    require(log_count(c, RESTARTING) == restarts + 1,
            f"C restarted in place {log_count(c, RESTARTING) - restarts} times to move the snapshot in, expected once")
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


def running_and_behind(relay, a, b, state):
    """16c. B, running and cut off with one unsent write, restarts itself when it reads behind, and catches up."""
    database, device = a.database, b.device_id()
    gate = Gate(relay.url)
    b.point_at(gate.url)
    a.write([create(ALPHA, "through-gate", "one")])
    expect(state, ALPHA, "through-gate", "one")
    wait("B to sync through the gate", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    gate.open = False
    time.sleep(3)
    head = stream_head(relay, database, device)
    b.write([create(ALPHA, "from-b", "unsent-while-cut-off")])
    a.write([create(ALPHA, "while-b-away", "two")])
    wait("A to upload", a.synced_up)
    report = a.snapshot_now()
    swept(a, report["snapshot_seq"], seconds=300)
    require(stream_head(relay, database, device) == head, "B's unsent write reached the relay while the gate was shut")
    expect(state, ALPHA, "from-b", "unsent-while-cut-off")
    expect(state, ALPHA, "while-b-away", "two")
    pid, served, restarts = b.node.process.pid, log_count(b, SERVING), log_count(b, RESTARTING)
    log = b.node.output / "node.log"
    at = position(log)
    gate.open = True
    wait("B to restart itself and serve again", lambda: log_count(b, SERVING) > served, seconds=300)
    require(b.node.process.poll() is None and b.node.process.pid == pid, "B is not the process it was")
    require(log_count(b, RESTARTING) == restarts + 2,
            f"B restarted in place {log_count(b, RESTARTING) - restarts} times, expected twice (behind, then the move)")
    wait("B to hold what A holds and A to hold B's unsent write", lambda: quiet(lambda: converged((a, b), state)))
    require(mark_of(b, database) is None, f"B's catch-up mark is still there: {mark_of(b, database)!r}")
    caught_up = side_by_side("running", {"personal (device B)": trail(log, at, database)})
    require(b.device_id() == device, "B has another device id")
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 1,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 1}")
    b.point_at(relay.url)
    b.write([create(ALPHA, "from-b-next", "after-catch-up")])
    expect(state, ALPHA, "from-b-next", "after-catch-up")
    wait("A to hold B's next write", lambda: converged((a, b), state))
    wait("B to upload", b.synced_up)
    require(stream_head(relay, database, device) == head + 2,
            f"B's stream is at {stream_head(relay, database, device)}, expected {head + 2}")
    print(f"16c. B, running and cut off with one unsent write, read behind after snapshot {report['snapshot_seq']}, "
          f"restarted itself in place (pid {pid} kept) and caught up: its stream on the relay at {head}, then "
          f"{head + 1} with the unsent write, then {head + 2}; it equals A", flush=True)
    return {"snapshot_seq": report["snapshot_seq"], "pid": pid, "stream_before": head,
            "stream_after_unsent": head + 1, "stream_after_next": head + 2, "catch_up": caught_up}


def quiet(probe):
    """`probe()`, or False while the node's socket is away."""
    try:
        return probe()
    except Exception:  # noqa: BLE001 the node restarts in place: its socket is away for that long
        return False
