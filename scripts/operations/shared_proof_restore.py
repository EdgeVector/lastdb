"""Step 8 of shared_database_proof.py: the owner's one snapshot, the sweep, and the catch-ups it serves.

The publisher takes a snapshot of the shared database and sweeps the relay
(`lastdb backup snapshot --database` and `lastdb backup reclaim --database`, the
personal commands). The relay then drops every entry the snapshot covers. A device
that needs those entries is behind (HTTP 410). It catches up when its node starts,
before it serves: it takes the snapshot in place of its store, in the same home.

- member C, stopped before the sweep, catches up when it starts;
- a third publisher device that joins by `databaseId` after the sweep, and a new member D that
  accepts the link after it, find out in their first turn, leave the mark, and catch up at the
  next start (the proof restarts them);
- member A, which proposed before, and the second publisher device, which wrote before, go
  offline, each sign one more entry that stays unsent, and are stopped. The publisher writes,
  snapshots and sweeps. Each then starts behind and keeps its own stream: the same device id,
  the unsent entry reaches the relay under the next number of its stream and is decided or
  converges, and the entry after it takes the number after that (`prove_own_stream`).

Each one reports the snapshot it installed in `log-sync/<db>/snapshot-known.json`
and converges with every other node.
"""
import json
import os
import re
import subprocess
import time

from record_runs import held, require
from shared_proof_relay import stream_head
import v1_records as v1

# A relay address nothing listens on: a device that starts with it is offline.
NO_RELAY = "http://127.0.0.1:9"
KEPT_LINE = "took the newest snapshot and kept its own stream"


def cli(device, *arguments):
    """Run `lastdb` against the running daemon of `device`. Returns the JSON it printed."""
    env = {name: value for name, value in os.environ.items() if not name.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(device.node.socket), LASTDB_HOME=str(device.node.home))
    result = subprocess.run([str(device.cli), *arguments], capture_output=True, text=True,
                            timeout=600, check=False, env=env)
    require(result.returncode == 0,
            f"{device.name}: lastdb {' '.join(arguments[:2])} failed: {result.stderr[-1500:]}")
    return json.loads(result.stdout[result.stdout.index("{"):])


def known(device):
    """The snapshot this device knows for its shared database, or None."""
    path = device.node.home / "log-sync" / str(device.db) / "snapshot-known.json"
    return json.loads(path.read_text()) if path.is_file() else None


def write(device, schema, key, note):
    item = v1.create_item(schema, {"hash": key}, {"id": key, "note": note}, database=device.db)
    status, reply = device.post("/v1/write", {"mutations": [item]})
    require(status == 200, f"{device.name} write {key}: HTTP {status} {reply!r}")


def mark_of(device):
    """The catch-up mark of the device's shared database, or None."""
    path = device.node.home / "log-sync" / str(device.db) / "restore-pending"
    return json.loads(path.read_text()) if path.is_file() else None


def restart_behind(device, kit):
    """A running device found the database behind and left the mark. Its next start catches up."""
    found = kit.wait(f"{device.name} to find it is behind and leave the mark", lambda: mark_of(device))
    require(found.get("phase") == "behind", f"{device.name}: the mark is {found!r}")
    device.node.stop()
    device.node.start()
    require(mark_of(device) is None, f"{device.name}: the mark is still there after the start: {mark_of(device)!r}")


def kept_stream(device):
    """What the node logged when its store took the snapshot: the last such line, as its fields."""
    lines = [line for line in (device.out / "node.log").read_text().splitlines() if KEPT_LINE in line]
    require(lines, f"{device.name}: the node did not log that it kept its own stream")
    plain = re.sub(r"\x1b\[[0-9;]*m", "", lines[-1])
    return {name: int(value) for name, value in re.findall(r'(snapshot_seq|own_head|unsent)"?[=:]\s*(\d+)', plain)}


def installed(device, kit, snapshot_seq):
    """Wait until `device` installed the owner's snapshot `snapshot_seq`."""
    def probe():
        found = known(device)
        return found if found and found.get("state") == "installed" else None
    found = kit.wait(f"{device.name} to install the owner's snapshot", probe)
    require(found.get("snapshot_seq") == snapshot_seq,
            f"{device.name} installed snapshot {found.get('snapshot_seq')}, expected {snapshot_seq}")
    return found


def prove_restore(pub, pub3, c, d, nodes, kit):
    """The owner publishes one snapshot and sweeps; C, a third publisher device and D restore."""
    c.node.stop()
    write(pub, kit.schema, "s1", "before-sweep")
    kit.converge([node for node in nodes if node is not c], "s1", "before-sweep", pub.key, pub.key)
    snapshot = cli(pub, "backup", "snapshot", "--database", pub.db, "--wait")
    taken = known(pub)
    require(taken and taken.get("state") == "published", f"publisher snapshot record: {taken!r}")
    seq = taken["snapshot_seq"]
    require(taken.get("streams", 0) > 1, f"the snapshot names only {taken.get('streams')} stream(s)")
    reclaim = cli(pub, "backup", "reclaim", "--database", pub.db, "--wait")
    print(f"8. publisher snapshot {seq} of the shared database over {taken['streams']} streams; "
          f"sweep {reclaim!r}", flush=True)

    # C read up to a position the relay no longer holds: the read is 410, and C restores.
    c.node.start()
    kit.converge((c,), "s1", "before-sweep", pub.key, pub.key)
    installed(c, kit, seq)
    kit.converge((c,), "k1", "a2", kit.a_key, kit.a_key)
    print("8b. member C, behind the sweep, restored from the owner's snapshot and read on", flush=True)

    # A third publisher device joins after the sweep: the snapshot is its start.
    kit.write_credentials(pub3)
    pub3.db = pub.db
    pub3.act(action="create", name="circles", sharingMode="whole_database", databaseId=pub.db)
    restart_behind(pub3, kit)
    kit.converge((pub3,), "s1", "before-sweep", pub.key, pub.key)
    installed(pub3, kit, seq)
    kit.converge((pub3,), "k1", "a2", kit.a_key, kit.a_key)
    write(pub3, kit.schema, "s3", "from-pub3")
    kit.converge(nodes + (pub3,), "s3", "from-pub3", pub.key, pub.key)
    print("8c. a third publisher device restored from the snapshot, wrote, and every node converged", flush=True)

    # A new member accepts after the sweep, restores, and then proposes.
    d.db = pub.db
    d.act(action="accept", link=pub.act(action="share_link", database=pub.db)["link"])
    pub.act(action="grant", database=pub.db, grantee=d.key, role="submit",
            until_ms=int(time.time() * 1000) + kit.long_grant_ms)
    # Written after the grant on the same device stream: D holds s4 only once it read the grant.
    write(pub, kit.schema, "s4", "after-grant")
    restart_behind(d, kit)
    kit.converge((d,), "s3", "from-pub3", pub.key, pub.key)
    installed(d, kit, seq)
    kit.converge((d,), "s4", "after-grant", pub.key, pub.key)
    kit.proposals["d-create-k4"] = (d, d.propose("create", "k4", {"id": "k4", "note": "d4"}, {"type": "absent"}))
    kit.settle({"d-create-k4": kit.proposals["d-create-k4"]}, {"d-create-k4": "published"})
    kit.converge(nodes + (pub3, d), "k4", "d4", d.key, d.key)
    print("8d. a new member restored from the snapshot, proposed, and every node holds its record", flush=True)
    return {"snapshot_seq": seq, "streams": taken["streams"], "snapshot": snapshot, "reclaim": reclaim}


def device_id(device):
    return (device.node.home / "log-sync" / "device-id").read_text().strip()


def prove_own_stream(pub, pub2, a, nodes, kit, relay):
    """8e. A member that proposed and an owner device that wrote start behind, each with one unsent entry."""
    away = (a, pub2)
    others = tuple(node for node in nodes if node not in away)
    devices = {device.name: device_id(device) for device in away}
    decided = kit.proposals["a-create-k3"]
    # Offline: the node runs, its relay does not answer. One more entry each, and it stays unsent.
    for device in away:
        device.node.stop()
        device.node.environment["LASTDB_RELAY_URL"] = NO_RELAY
    before = {device.name: stream_head(relay, device, pub.db) for device in away}
    require(all(before.values()), f"a device signed nothing before it went offline: {before!r}")
    for device in away:
        device.node.start()
    unsent = a.propose("create", "k5", {"id": "k5", "note": "a5"}, {"type": "absent"})
    write(pub2, kit.schema, "w5", "pub2-offline")
    require(a.status(unsent) == "submitted", f"A's offline proposal is {a.status(unsent)!r}")
    require(held(pub2.row("w5")["record"]).get("note") == "pub2-offline", "pub2 does not hold its offline write")
    for device in away:
        device.node.stop()
    # The publisher writes, snapshots and sweeps: both devices are now behind what the relay kept.
    write(pub, kit.schema, "s5", "while-away")
    kit.converge(others, "s5", "while-away", pub.key, pub.key)
    cli(pub, "backup", "snapshot", "--database", pub.db, "--wait")
    seq = known(pub)["snapshot_seq"]
    cli(pub, "backup", "reclaim", "--database", pub.db, "--wait")
    held_now = {device.name: stream_head(relay, device, pub.db) for device in away}
    require(held_now == before, f"an unsent entry reached the relay early: {before!r} then {held_now!r}")
    # Each starts behind and catches up before it serves, in the same home.
    for device in away:
        device.node.environment["LASTDB_RELAY_URL"] = relay.url
        device.node.start()
        installed(device, kit, seq)
        require(mark_of(device) is None, f"{device.name}: the mark is still there: {mark_of(device)!r}")
        require(device_id(device) == devices[device.name], f"{device.name} has another device id")
    kept = {device.name: kept_stream(device) for device in away}
    for device in away:
        found, head = kept[device.name], before[device.name]
        require(found.get("unsent") == 1 and found.get("own_head") == head + 1 and found.get("snapshot_seq") == seq,
                f"{device.name} kept {found!r}; expected one unsent entry after {head} and snapshot {seq}")
    kit.converge(away, "s5", "while-away", pub.key, pub.key)
    # The unsent entries arrive under the next number of each stream.
    kit.proposals["a-create-k5"] = (a, unsent)
    kit.settle({"a-create-k5": kit.proposals["a-create-k5"]}, {"a-create-k5": "published"})
    kit.converge(nodes, "k5", "a5", a.key, a.key)
    kit.converge(nodes, "w5", "pub2-offline", pub.key, pub.key)
    require(a.status(decided[1]) == "published", f"A lost a decision it held: {a.status(decided[1])!r}")
    arrived = {device.name: stream_head(relay, device, pub.db) for device in away}
    require(arrived[a.name] == before[a.name] + 1, f"A's stream is at {arrived[a.name]}, expected {before[a.name] + 1}")
    require(arrived[pub2.name] > before[pub2.name], f"pub2's stream did not move: {arrived[pub2.name]}")
    # The next entry of each continues the stream.
    kit.proposals["a-create-k6"] = (a, a.propose("create", "k6", {"id": "k6", "note": "a6"}, {"type": "absent"}))
    kit.settle({"a-create-k6": kit.proposals["a-create-k6"]}, {"a-create-k6": "published"})
    write(pub2, kit.schema, "w6", "pub2-back")
    kit.converge(nodes, "k6", "a6", a.key, a.key)
    kit.converge(nodes, "w6", "pub2-back", pub.key, pub.key)
    after = {device.name: stream_head(relay, device, pub.db) for device in away}
    require(after[a.name] == before[a.name] + 2, f"A's stream is at {after[a.name]}, expected {before[a.name] + 2}")
    require(after[pub2.name] > arrived[pub2.name], f"pub2's stream did not continue: {after[pub2.name]}")
    require({device.name: device_id(device) for device in away} == devices, "a device id changed")
    print(f"8e. member A and the second publisher device started behind, each with one unsent entry, and kept "
          f"their own streams: before {before}, kept {kept}, after the unsent entry {arrived}, after the next {after}",
          flush=True)
    return {"snapshot_seq": seq, "stream_before": before, "kept": kept, "stream_after_unsent": arrived,
            "stream_after_next": after, "device_ids": devices}
