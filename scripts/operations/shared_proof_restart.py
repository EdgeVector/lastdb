"""Step 8f of shared_database_proof.py: a running node that falls behind restarts itself in place.

A node whose sync turn reads behind what the relay kept (HTTP 410) leaves the catch-up mark, stops
cleanly and runs its own program again in the same process. That start installs the snapshot beside
the store and re-launches once more, so the files move in before the store opens; then it serves. Four running nodes fall behind in one sweep, and none is restarted by the proof:

- member B and the third publisher device are cut off from the relay (a gate in front of it answers
  503), each sign one entry that stays unsent, and get the relay back after the sweep. Each restarts
  itself: the same process id, one more start, the sockets answer again, the same device id, the
  unsent entry reaches the relay under the next number of its stream;
- member D is frozen over the sweep, and its staging folder cannot be cleared. It restarts itself
  once, the start records the cause in the mark, and the node serves the data it had. It does not
  restart again. After the folder is repaired, the next start catches it up;
- member C is frozen over the sweep while an updater's write hold is set (`prepare-stop`). It leaves
  the mark and does not restart while the hold is set. It restarts when the hold is cancelled.

The step also counts the restarts no step planned: a connected node that a sweep pushed behind.
"""
import os
import shutil
import signal
import time

from personal_proof_gate import Gate
from proof_catch_up_trail import position, side_by_side, trail
from record_runs import require
from shared_proof_relay import stream_head
from shared_proof_restore import (
    answers, boots, cli, device_id, installed, known, mark_of, restarts_itself, write)

RESTARTING = "lastdbd: restarting in place"
# Re-launches the steps plan. A catch-up re-launches once to move the snapshot in, and a running node
# once more when it reads behind: C stopped (8b) 1; the third publisher device and D joining (8c, 8d)
# 2 each; A and the second publisher device stopped (8e) 1 each; B and the third publisher device
# running (8f) 2 each; D failing, then repaired (8g) 1 and 1; C held (8h) 2.
PLANNED = 15


def freeze(device, frozen):
    os.kill(device.node.process.pid, signal.SIGSTOP if frozen else signal.SIGCONT)


def self_restarts(members):
    """How often each node restarted itself in place, and how many of those no step planned."""
    found = {member.name: (member.out / "node.log").read_text(errors="replace").count(RESTARTING)
             for member in members}
    return {"by_node": found, "planned": PLANNED, "unplanned": sum(found.values()) - PLANNED}


def cut_off(pub, cut, c, d, rest, kit, relay, gate):
    """B and the third publisher device lose the relay with one unsent entry each; C and D freeze; the owner sweeps."""
    c.node.call("/api/system/prepare-stop", {"upload": False, "deadline_ms": 1000, "hold_ms": 900_000})
    gate.open = False
    time.sleep(3)
    before = {device.name: stream_head(relay, device, pub.db) for device in cut}
    b, pub3 = cut
    unsent = b.propose("create", "k7", {"id": "k7", "note": "b7"}, {"type": "absent"})
    write(pub3, kit.schema, "w7", "pub3-cut-off")
    for device in (c, d):
        freeze(device, True)
    blocked = d.node.home / "received-databases" / str(pub.db) / "replica.restore"
    blocked.mkdir()
    (blocked / "kept").write_text("this folder cannot be cleared")
    blocked.chmod(0o500)
    write(pub, kit.schema, "s7", "while-cut-off")
    kit.converge(rest, "s7", "while-cut-off", pub.key, pub.key)
    cli(pub, "backup", "snapshot", "--database", pub.db, "--wait")
    seq = known(pub)["snapshot_seq"]
    cli(pub, "backup", "reclaim", "--database", pub.db, "--wait")
    require({device.name: stream_head(relay, device, pub.db) for device in cut} == before,
            f"an unsent entry reached the relay while the gate was shut: {before!r}")
    return before, unsent, blocked, seq


def failed_catch_up(pub, d, kit, booted, pid, blocked, seq):
    """8g. D cannot clear its staging folder: one restart, the cause in the mark, the old data, no second restart."""
    freeze(d, False)
    restarts_itself(d, kit, booted, pid, caught_up=False)
    failed = mark_of(d)
    require(failed and failed.get("phase") == "behind" and "earlier restore" in str(failed.get("cause")),
            f"D's mark after the failed catch-up: {failed!r}")
    require(d.row("seed") is not None and d.row("s7") is None, "D does not serve the data it had")
    time.sleep(15)
    require(boots(d) == booted + 1 and d.node.process.poll() is None,
            f"D restarted again after a failed catch-up: {boots(d)} starts, expected {booted + 1}")
    require(mark_of(d) == failed, f"D's mark changed while it waited: {mark_of(d)!r}")
    blocked.chmod(0o700)
    shutil.rmtree(blocked)
    d.node.stop()
    d.node.start()
    installed(d, kit, seq)
    kit.converge((d,), "s7", "while-cut-off", pub.key, pub.key)
    print(f"8g. member D could not clear its staging folder: one restart, mark {failed!r}, the old data served, "
          f"no second restart in 15 s; the next start caught it up", flush=True)
    return failed


def held_by_updater(pub, c, kit, booted, pid, seq):
    """8h. C does not restart while an updater's prepare-stop hold is set; it does when the hold is cancelled."""
    freeze(c, False)
    held_mark = kit.wait("C to find it is behind and leave the mark", lambda: mark_of(c))
    time.sleep(8)
    require(boots(c) == booted and answers(c), f"C restarted during a prepare-stop hold: {boots(c)} starts")
    c.node.call("/api/system/prepare-stop/cancel", {})
    restarts_itself(c, kit, booted, pid)
    installed(c, kit, seq)
    kit.converge((c,), "s7", "while-cut-off", pub.key, pub.key)
    print(f"8h. member C left the mark {held_mark!r} and did not restart while prepare-stop held writes; "
          f"it restarted and caught up when the hold was cancelled", flush=True)
    return held_mark


def prove_restart(pub, b, pub3, c, d, nodes, kit, relay):
    """8f. Running nodes fall behind in one sweep and restart themselves; a failed catch-up does not loop."""
    cut, rest = (b, pub3), tuple(node for node in nodes if node not in (b, pub3, c, d))
    gate = Gate(relay.url)
    for device in cut:
        device.node.stop()
        device.node.environment["LASTDB_RELAY_URL"] = gate.url
        device.node.start()
    write(pub, kit.schema, "s6", "through-the-gate")
    kit.converge(cut, "s6", "through-the-gate", pub.key, pub.key)
    devices = {device.name: device_id(device) for device in (b, pub3, c, d)}
    before, unsent, blocked, seq = cut_off(pub, cut, c, d, rest, kit, relay, gate)
    booted = {device.name: boots(device) for device in (b, pub3, c, d)}
    pids = {device.name: device.node.process.pid for device in (b, pub3, c, d)}

    # The relay is back: each node reads behind, restarts itself and catches up with its unsent entry.
    at = {device.name: position(device.out / "node.log") for device in cut}
    gate.open = True
    running = {}
    for device, kind in zip(cut, ("received (member B)", "owned (the third publisher device)")):
        restarts_itself(device, kit, booted[device.name], pids[device.name])
        installed(device, kit, seq)
        running[kind] = trail(device.out / "node.log", at[device.name], str(pub.db))
        require(device_id(device) == devices[device.name], f"{device.name} has another device id")
    side_by_side("running", running)
    kit.converge(cut, "s7", "while-cut-off", pub.key, pub.key)
    kit.proposals["b-create-k7"] = (b, unsent)
    kit.settle({"b-create-k7": kit.proposals["b-create-k7"]}, {"b-create-k7": "published"})
    live = rest + cut
    kit.converge(live, "k7", "b7", b.key, b.key)
    kit.converge(live, "w7", "pub3-cut-off", pub.key, pub.key)
    arrived = {device.name: stream_head(relay, device, pub.db) for device in cut}
    require(arrived[b.name] == before[b.name] + 1, f"B's stream is at {arrived[b.name]}, expected {before[b.name] + 1}")
    require(arrived[pub3.name] > before[pub3.name], f"the third publisher device's stream did not move: {arrived!r}")
    kit.proposals["b-create-k8"] = (b, b.propose("create", "k8", {"id": "k8", "note": "b8"}, {"type": "absent"}))
    kit.settle({"b-create-k8": kit.proposals["b-create-k8"]}, {"b-create-k8": "published"})
    write(pub3, kit.schema, "w8", "pub3-back")
    kit.converge(live, "k8", "b8", b.key, b.key)
    kit.converge(live, "w8", "pub3-back", pub.key, pub.key)
    after = {device.name: stream_head(relay, device, pub.db) for device in cut}
    require(after[b.name] == before[b.name] + 2, f"B's stream is at {after[b.name]}, expected {before[b.name] + 2}")
    print(f"8f. member B and the third publisher device, running and cut off with one unsent entry each, "
          f"restarted themselves (pids {[pids[device.name] for device in cut]} kept) and caught up: streams on "
          f"the relay before {before}, after the unsent entry {arrived}, after the next {after}", flush=True)
    failed = failed_catch_up(pub, d, kit, booted[d.name], pids[d.name], blocked, seq)
    held_mark = held_by_updater(pub, c, kit, booted[c.name], pids[c.name], seq)
    require({device.name: device_id(device) for device in (b, pub3, c, d)} == devices, "a device id changed")
    return {"snapshot_seq": seq, "stream_before": before, "stream_after_unsent": arrived, "stream_after_next": after,
            "pids": pids, "failed_mark": failed, "held_mark": held_mark, "catch_up": running}
