"""Step 8i of shared_database_proof.py: the relay goes away after a behind device installed the snapshot.

A start does not serve a database before its store holds what this device wrote, while the relay
answers (8f). When the relay cannot be reached, the node serves the store it has and says so. Member B
and the third publisher device are behind as in 8f: the relay holds one entry of each after the
position the snapshot has of its stream, and each holds one unsent entry. This time each has a gate of
its own, and the gate shuts the moment the start of its node has installed the snapshot and kept the
own stream (the node prints `replacing`), so the node cannot read its own entry back.

- Each serves the snapshot. `cloud_sync.databases.<id>.catch_up` of `/api/status` says `applying`, the
  relay's answer and `relay_reached: false`, and the mark is still there. The third publisher device
  does not hold its two writes; member B still knows its two proposals as pending.
- The third publisher device takes a write while it waits, and reads it.
- The relay comes back. The next turn of each reads its entry back and applies the unsent one: every
  node holds every record, the proposals are decided, the status and the mark are gone, and each
  stream goes on with the next numbers. No node starts again.

It is the same step as 16d of the personal database proof, and the three kinds leave the same trail.
"""
import time

from personal_proof_gate import Gate
from proof_catch_up_trail import position, replacing, said, side_by_side, trail
from record_runs import held, require
from shared_proof_relay import stream_head
from shared_proof_restore import (
    boots, cli, device_id, installed, known, mark_of, restarts_itself, sent_past_the_snapshot, write)


def catch_up_status(device):
    """`cloud_sync.databases.<database>.catch_up` of /api/status, or None."""
    try:
        sync = device.node.call("/api/status")[0]["status"]["cloud_sync"]
    except Exception:  # noqa: BLE001 the node restarts in place: its socket is away for that long
        return None
    return ((sync.get("databases") or {}).get(str(device.db)) or {}).get("catch_up")


def note(device, key):
    """The note of the record `key` as `device` holds it, or None."""
    row = device.row(key)
    return held(row["record"]).get("note") if row else None


def behind_the_gates(pub, cut, rest, kit, relay, gates):
    """The owner sweeps while the two devices cannot read; each then has one entry on the relay after the snapshot and one unsent."""
    b, pub3 = cut
    write(pub, kit.schema, "s9", "through-the-gates")
    kit.converge(cut, "s9", "through-the-gates", pub.key, pub.key)
    for gate in gates.values():
        gate.refused = ("/log/read",)
    time.sleep(1.5)
    floor = {device.name: stream_head(relay, device, pub.db) for device in cut}
    write(pub, kit.schema, "s10", "in-the-snapshot")
    kit.converge(rest, "s10", "in-the-snapshot", pub.key, pub.key)
    cli(pub, "backup", "snapshot", "--database", pub.db, "--wait")
    seq = known(pub)["snapshot_seq"]
    cli(pub, "backup", "reclaim", "--database", pub.db, "--wait")
    sent, before = sent_past_the_snapshot(pub, b, pub3, kit, relay, "10s", floor)
    for gate in gates.values():
        gate.open = False
    time.sleep(1.5)
    unsent = b.propose("create", "k10", {"id": "k10", "note": "b10"}, {"type": "absent"})
    write(pub3, kit.schema, "w10", "pub3-unsent")
    time.sleep(1.5)
    require({device.name: stream_head(relay, device, pub.db) for device in cut} == before,
            f"an unsent entry reached the relay while the gates were shut: {before!r}")
    return seq, floor, before, sent, unsent


def serves_without_its_entries(device, kit, gate, booted, pid):
    """The node restarted itself, lost the relay after it installed the snapshot, and serves and says so."""
    restarts_itself(device, kit, booted, pid, caught_up=False)
    require(not gate.open, f"the relay did not go away when {device.name} had installed the snapshot")
    status = kit.wait(f"the status of {device.name} to say why its catch-up waits",
                      lambda: (catch_up_status(device) or {}).get("cause") and catch_up_status(device))
    require(status.get("phase") == "applying" and status.get("relay_reached") is False
            and "HTTP 503" in status["cause"],
            f"{device.name} does not say that it serves without its own entries because the relay is away: {status!r}")
    require((mark_of(device) or {}).get("phase") == "applying", f"{device.name}: the mark is {mark_of(device)!r}")
    require(note(device, "s10") == "in-the-snapshot", f"{device.name} does not serve the snapshot")
    return status


def prove_cut_off(pub, b, pub3, nodes, kit, relay):
    """8i. B and the third publisher device lose the relay after the snapshot is installed: each serves, says so, and catches up later."""
    cut, rest = (b, pub3), tuple(node for node in nodes if node not in (b, pub3))
    kinds = dict(zip((b.name, pub3.name), ("received (member B)", "owned (the third publisher device)")))
    gates = {}
    for device in cut:
        gates[device.name] = Gate(relay.url)
        device.node.stop()
        device.node.environment["LASTDB_RELAY_URL"] = gates[device.name].url
        device.node.start()
    devices = {device.name: device_id(device) for device in cut}
    seq, floor, before, sent, unsent = behind_the_gates(pub, cut, rest, kit, relay, gates)
    booted = {device.name: boots(device) for device in cut}
    pids = {device.name: device.node.process.pid for device in cut}
    at = {device.name: position(device.out / "node.log") for device in cut}
    for device in cut:
        gate, log, start = gates[device.name], device.out / "node.log", at[device.name]
        gate.shut_when = lambda log=log, start=start: said(log, start, replacing(str(pub.db)))
        gate.refused = ()
        gate.open = True
    status = {device.name: serves_without_its_entries(device, kit, gates[device.name], booted[device.name],
                                                      pids[device.name]) for device in cut}
    without = {key: note(pub3, key) for key in ("w10s", "w10")}
    require(without == {"w10s": None, "w10": None},
            f"the third publisher device, cut off, holds a write the snapshot does not hold: {without!r}")
    known_as = {"sent": b.status(sent), "unsent": b.status(unsent)}
    require(known_as == {"sent": "pending", "unsent": "pending"}, f"B lost a proposal of its own: {known_as!r}")
    # A turn that could not read when the relay came back the first time may have sent the entry that
    # was unsent then, before the node learned that it is behind. Nothing is sent from here on.
    during = {device.name: stream_head(relay, device, pub.db) for device in cut}
    write(pub3, kit.schema, "w10w", "pub3-while-the-relay-is-away")
    require(note(pub3, "w10w") == "pub3-while-the-relay-is-away",
            "the third publisher device does not hold the write it took while it waited for the relay")
    time.sleep(3)
    now = {device.name: stream_head(relay, device, pub.db) for device in cut}
    require(now == during and all(before[name] <= now[name] <= before[name] + 1 for name in now),
            f"an entry reached the relay while the gates were shut: {before!r}, then {during!r}, then {now!r}")

    for gate in gates.values():
        gate.open = True
    rows = {}
    for device in cut:
        kit.wait(f"{device.name} to end its catch-up",
                 lambda device=device: mark_of(device) is None and catch_up_status(device) is None)
        installed(device, kit, seq)
        rows[kinds[device.name]] = trail(device.out / "node.log", at[device.name], str(pub.db))
    side_by_side("cut_off", rows)
    kit.proposals.update({"b-create-k10s": (b, sent), "b-create-k10": (b, unsent)})
    kit.settle({name: kit.proposals[name] for name in ("b-create-k10s", "b-create-k10")},
               {"b-create-k10s": "published", "b-create-k10": "published"})
    live = rest + cut
    for key, text, by in (("s10", "in-the-snapshot", pub), ("k10s", "b10s", b), ("k10", "b10", b),
                          ("w10s", "pub3-sent-after-the-snapshot", pub), ("w10", "pub3-unsent", pub),
                          ("w10w", "pub3-while-the-relay-is-away", pub)):
        kit.converge(live, key, text, by.key, by.key)
    arrived = {device.name: stream_head(relay, device, pub.db) for device in cut}
    require(arrived[b.name] == before[b.name] + 1, f"B's stream is at {arrived[b.name]}, expected {before[b.name] + 1}")
    require(arrived[pub3.name] > before[pub3.name] + 1, f"the third publisher device's stream did not move: {arrived!r}")
    kit.proposals["b-create-k11"] = (b, b.propose("create", "k11", {"id": "k11", "note": "b11"}, {"type": "absent"}))
    kit.settle({"b-create-k11": kit.proposals["b-create-k11"]}, {"b-create-k11": "published"})
    write(pub3, kit.schema, "w11", "pub3-after-the-cut")
    kit.converge(live, "k11", "b11", b.key, b.key)
    kit.converge(live, "w11", "pub3-after-the-cut", pub.key, pub.key)
    after = {device.name: stream_head(relay, device, pub.db) for device in cut}
    require(after[b.name] == before[b.name] + 2, f"B's stream is at {after[b.name]}, expected {before[b.name] + 2}")
    require(after[pub3.name] > arrived[pub3.name], f"the third publisher device's stream did not continue: {after!r}")
    require({device.name: boots(device) for device in cut} == {name: count + 1 for name, count in booted.items()},
            "a node started again after the relay came back")
    require({device.name: device_id(device) for device in cut} == devices, "a device id changed")
    print(f"8i. member B and the third publisher device lost the relay after they installed snapshot {seq} (their "
          f"streams through {floor} in the snapshot, through {during} on the relay, one more entry signed each). Each "
          f"served the snapshot and said so: {status!r}. The third publisher device did not hold its two writes "
          f"({without!r}) and took one more; B knew its proposals as {known_as!r}. When the relay came back, a turn "
          f"of each read its entry back and applied the unsent one: streams on the relay then {arrived}, after the "
          f"next {after}; every node holds every record", flush=True)
    return {"snapshot_seq": seq, "snapshot_holds_own_through": floor, "relay_held_own_through": during,
            "status": status, "served_without": without, "proposals_known_as": known_as,
            "stream_after": after, "catch_up": rows}
