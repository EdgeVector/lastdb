"""Step 8 of shared_database_proof.py: the owner's one snapshot, the sweep, and the catch-ups it serves.

The publisher takes a snapshot of the shared database and sweeps the relay
(`lastdb cloud snapshot --database` and `lastdb cloud sweep --database`, the
personal commands). The relay then drops every entry the snapshot covers. A device
that needs those entries is behind (HTTP 410). It catches up when its node starts,
before it serves: it takes the snapshot in place of its store, in the same home.

- member C, stopped before the sweep, catches up when it starts;
- a third publisher device that joins by `database_id` after the sweep takes the snapshot before
  its store opens. A new member D accepts the link after the sweep and before its grant: the
  database waits, with its store closed, and the turn after the grant takes the snapshot and opens
  the store. Neither node restarts;
- member A, which proposed before, and the second publisher device, which wrote before, go
  offline, each sign one more entry that stays unsent, and are stopped. The publisher writes,
  snapshots and sweeps. Each then starts behind and keeps its own stream: the same device id,
  the unsent entry reaches the relay under the next number of its stream and is decided or
  converges, and the entry after it takes the number after that (`prove_own_stream`).

Each one reports the snapshot it installed in `log-sync/<db>/snapshot-known.json`
and converges with every other node.
"""
import http.client
import json
import os
import subprocess
import time

from personal_proof_gate import Gate
from proof_catch_up_trail import position, side_by_side, trail
from record_runs import held, require
from shared_proof_relay import stream_head
from shared_proof_waiting import GRANT, waits
import v1_records as v1

# A relay address nothing listens on: a device that starts with it is offline.
NO_RELAY = "http://127.0.0.1:9"
# A relay that answers late (8e): this many listings of streams, each after this many seconds. One
# answer stays well inside the 5 seconds a start waits for it; the listings of one database together
# (the owner and at least two members that propose) do not.
LATE_LISTINGS, LATE_SECONDS = 8, 2.0


def cli(device, *arguments):
    """Run `lastdb` against the running daemon of `device`. Returns the JSON it printed."""
    keep_lastdb = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
    env = {name: value for name, value in os.environ.items()
           if name in keep_lastdb or not name.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(device.node.socket), LASTDB_HOME=str(device.node.home))
    prefix = []
    direct_environment = getattr(device, "direct_cli_environment", None)
    if direct_environment is not None:
        env = direct_environment()
        prefix = ["--data-dir", str(device.node.home)]
    result = subprocess.run([str(device.cli), *prefix, *arguments], capture_output=True, text=True,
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
    status, reply = device.post("/app/write", v1.contract.write_request([item]))
    require(status == 200, f"{device.name} write {key}: HTTP {status} {reply!r}")


def mark_of(device):
    """The catch-up mark of the device's shared database, or None."""
    path = device.node.home / "log-sync" / str(device.db) / "restore-pending"
    return json.loads(path.read_text()) if path.is_file() else None


SERVING = "lastdbd serving the owner socket"


def boots(device):
    """How often the node of `device` started to serve, in its log."""
    return (device.out / "node.log").read_text(errors="replace").count(SERVING)


def answers(device):
    """True when the app socket of `device` answers a read."""
    try:
        return device.row("seed") is not None
    except (OSError, http.client.HTTPException):
        return False


def restarts_itself(device, kit, booted, pid, caught_up=True):
    """A running node found the database behind: it restarts in place, as the same process, and serves again."""
    kit.wait(f"{device.name} to restart itself in place", lambda: boots(device) > booted)
    process = device.node.process
    require(process.poll() is None and process.pid == pid, f"{device.name} is not the process it was ({pid})")
    kit.wait(f"{device.name} to answer on its socket again", lambda: answers(device))
    require(boots(device) == booted + 1, f"{device.name} started {boots(device) - booted} times")
    if caught_up:
        require(mark_of(device) is None, f"{device.name}: the mark is still there: {mark_of(device)!r}")


def joins_in_place(device, booted, pid):
    """A node that joined a database the owner swept took the snapshot before the store opened: the join
    answered with the database caught up, and the node is the process it was and did not start again."""
    process = device.node.process
    require(process.poll() is None and process.pid == pid, f"{device.name} is not the process it was ({pid})")
    require(boots(device) == booted, f"{device.name} started {boots(device) - booted} times to join")
    require(mark_of(device) is None, f"{device.name}: the mark is still there: {mark_of(device)!r}")
    require(answers(device), f"{device.name} does not hold the seed record after the join")


def installed(device, kit, snapshot_seq):
    """Wait until `device` installed the owner's snapshot `snapshot_seq`."""
    def probe():
        found = known(device)
        return found if found and found.get("state") == "installed" else None
    found = kit.wait(f"{device.name} to install the owner's snapshot", probe)
    require(found.get("seq") == snapshot_seq,
            f"{device.name} installed snapshot {found.get('seq')}, expected {snapshot_seq}")
    return found


def sent_past_the_snapshot(pub, b, pub3, kit, relay, key, floor):
    """B and the third publisher device, which cannot read, each send one entry after the owner's snapshot.

    The snapshot holds each stream through `floor`. The relay takes the next entry of each, and the
    owner's first device reads it: the entry is on the relay after the snapshot's position.
    """
    sent = b.propose("create", f"k{key}", {"id": f"k{key}", "note": f"b{key}"}, {"type": "absent"})
    write(pub3, kit.schema, f"w{key}", "pub3-sent-after-the-snapshot")
    kit.wait("the relay to hold B's proposal while B cannot read",
             lambda: stream_head(relay, b, pub.db) == floor[b.name] + 1)
    kit.converge((pub,), f"w{key}", "pub3-sent-after-the-snapshot", pub.key, pub.key)
    heads = {device.name: stream_head(relay, device, pub.db) for device in (b, pub3)}
    require(heads[pub3.name] > floor[pub3.name], f"the third publisher device sent nothing: {heads!r}")
    require(all(mark_of(device) is None for device in (b, pub3)), "a device that cannot read found out that it is behind")
    return sent, heads


def prove_restore(pub, pub3, c, d, nodes, kit):
    """The owner publishes one snapshot and sweeps; C, a third publisher device and D restore."""
    c.node.stop()
    write(pub, kit.schema, "s1", "before-sweep")
    kit.converge([node for node in nodes if node is not c], "s1", "before-sweep", pub.key, pub.key)
    snapshot = cli(pub, "cloud", "snapshot", "--database", pub.db, "--wait")
    taken = known(pub)
    require(taken and taken.get("state") == "published", f"publisher snapshot record: {taken!r}")
    seq = taken["seq"]
    require(taken.get("streams", 0) > 1, f"the snapshot names only {taken.get('streams')} stream(s)")
    reclaim = cli(pub, "cloud", "sweep", "--database", pub.db, "--wait")
    print(f"8. publisher snapshot {seq} of the shared database over {taken['streams']} streams; "
          f"sweep {reclaim!r}", flush=True)

    # C read up to a position the relay no longer holds: the read is 410, and C restores.
    # Its received database route must suffice without an account or home-wide relay.
    require(not (c.node.home / "cloud-credentials.json").exists(), "reader acquired cloud credentials")
    relay_override = c.node.environment["LASTDB_RELAY_URL"]
    c.node.environment["LASTDB_RELAY_URL"] = ""
    try:
        c.node.start()
        kit.converge((c,), "s1", "before-sweep", pub.key, pub.key)
        installed(c, kit, seq)
    finally:
        c.node.environment["LASTDB_RELAY_URL"] = relay_override
    kit.converge((c,), "k1", "a2", kit.a_key, kit.a_key)
    print("8b. unpaid member C, behind the sweep and without a home relay override, restored from the owner's snapshot and read on", flush=True)

    # A third publisher device joins after the sweep: the snapshot is its start.
    kit.enroll_publisher(pub3)
    pub3.db = pub.db
    booted, pid, joined = boots(pub3), pub3.node.process.pid, {}
    at = position(pub3.out / "node.log")
    pub3.act(action="create", name="circles", database=pub.db)
    joins_in_place(pub3, booted, pid)
    kit.converge((pub3,), "s1", "before-sweep", pub.key, pub.key)
    installed(pub3, kit, seq)
    joined["owned (a third publisher device)"] = trail(pub3.out / "node.log", at, str(pub.db))
    kit.converge((pub3,), "k1", "a2", kit.a_key, kit.a_key)
    write(pub3, kit.schema, "s3", "from-pub3")
    kit.converge(nodes + (pub3,), "s3", "from-pub3", pub.key, pub.key)
    print("8c. a third publisher device restored from the snapshot, wrote, and every node converged", flush=True)

    # A new member accepts after the sweep and before the owner granted it anything. The relay lets it
    # read no birth, so the database waits and its store is not open. The turn after the grant learns
    # the birth, installs the snapshot and opens the store: the node does not restart.
    d.db = pub.db
    booted, pid, at = boots(d), d.node.process.pid, position(d.out / "node.log")
    d.act(action="accept", link=pub.act(action="share_link", database=pub.db)["link"])
    waited = waits(d, str(pub.db), GRANT, kit.wait)
    pub.act(action="grant", database=pub.db, grantee=d.key, role="submit",
            until_ms=int(time.time() * 1000) + kit.long_grant_ms)
    # Written after the grant on the same device stream: a node that holds s4 read past the grant, so
    # the relay holds the grant.
    write(pub, kit.schema, "s4", "after-grant")
    kit.converge((pub3,), "s4", "after-grant", pub.key, pub.key)
    kit.wait(f"{d.name} to open the database after its grant", lambda: answers(d))
    joins_in_place(d, booted, pid)
    kit.converge((d,), "s3", "from-pub3", pub.key, pub.key)
    installed(d, kit, seq)
    joined["received (member D)"] = trail(d.out / "node.log", at, str(pub.db))
    side_by_side("joined", joined)
    kit.converge((d,), "s4", "after-grant", pub.key, pub.key)
    kit.proposals["d-create-k4"] = (d, d.propose("create", "k4", {"id": "k4", "note": "d4"}, {"type": "absent"}))
    kit.settle({"d-create-k4": kit.proposals["d-create-k4"]}, {"d-create-k4": "published"})
    kit.converge(nodes + (pub3, d), "k4", "d4", d.key, d.key)
    print(f"8d. a new member accepted before its grant and waited ({waited[:60]}), restored from the snapshot "
          f"once granted, proposed, and every node holds its record", flush=True)
    return {"seq": seq, "streams": taken["streams"], "snapshot": snapshot, "sweep": reclaim,
            "joined": joined}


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
    require(a.status(unsent) == "pending", f"A's offline proposal is {a.status(unsent)!r}")
    require(held(pub2.row("w5")["record"]).get("note") == "pub2-offline", "pub2 does not hold its offline write")
    for device in away:
        device.node.stop()
    # The publisher writes, snapshots and sweeps: both devices are now behind what the relay kept.
    write(pub, kit.schema, "s5", "while-away")
    kit.converge(others, "s5", "while-away", pub.key, pub.key)
    cli(pub, "cloud", "snapshot", "--database", pub.db, "--wait")
    seq = known(pub)["seq"]
    cli(pub, "cloud", "sweep", "--database", pub.db, "--wait")
    held_now = {device.name: stream_head(relay, device, pub.db) for device in away}
    require(held_now == before, f"an unsent entry reached the relay early: {before!r} then {held_now!r}")
    # Each starts behind and catches up before it serves, in the same home. The relay answers the
    # first listings of streams late: every answer comes, each after LATE_SECONDS. A start asks
    # the relay for the streams of the owner and of every member that proposes, one call each,
    # so the answers together take longer than the start waits for one. The start must still find
    # the database behind, and not serve first and restart.
    stopped = {}
    for device, kind in zip(away, ("received (member A)", "owned (the second publisher device)")):
        slow = Gate(relay.url)
        slow.late, slow.delay = LATE_LISTINGS, LATE_SECONDS
        device.node.environment["LASTDB_RELAY_URL"] = slow.url
        at = position(device.out / "node.log")
        device.node.start()
        require(slow.late < LATE_LISTINGS, f"{device.name} did not ask the relay through the gate")
        installed(device, kit, seq)
        require(mark_of(device) is None, f"{device.name}: the mark is still there: {mark_of(device)!r}")
        stopped[kind] = trail(device.out / "node.log", at, str(pub.db))
        require(device_id(device) == devices[device.name], f"{device.name} has another device id")
    side_by_side("stopped", stopped)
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
          f"their own streams: on the relay before {before}, after the unsent entry {arrived}, after the next {after}.", flush=True)
    again = after_the_second_open(pub, pub2, a, nodes, kit, seq)
    return {"seq": seq, "stream_before": before, "stream_after_unsent": arrived,
            "stream_after_next": after, "device_ids": devices, "catch_up": stopped,
            "after_the_second_open": again}


def after_the_second_open(pub, pub2, a, nodes, kit, seq):
    """8e, after it. The two nodes that opened their stores twice in one start go on as any node does.

    Each caught up in a start that closed every store and opened them again in the same process. Neither
    was restarted since. The owner device takes the snapshot of the database and sweeps the relay, which
    uses the node's one snapshot lane, its guard for cloud work and its sweep counters; the member
    proposes; and the turns after it run: every node holds what both wrote next, and none falls behind.
    """
    starts = {device.name: boots(device) for device in nodes}
    cli(pub2, "cloud", "snapshot", "--database", pub.db, "--wait")
    taken = known(pub2)
    require(taken and taken.get("state") == "published" and taken.get("seq", 0) > seq,
            f"the second publisher device did not publish the next snapshot after {seq}: {taken!r}")
    reclaim = cli(pub2, "cloud", "sweep", "--database", pub.db, "--wait")
    kit.proposals["a-create-k6b"] = (a, a.propose("create", "k6b", {"id": "k6b", "note": "a6b"}, {"type": "absent"}))
    kit.settle({"a-create-k6b": kit.proposals["a-create-k6b"]}, {"a-create-k6b": "published"})
    write(pub2, kit.schema, "w6b", "pub2-after-its-snapshot")
    kit.converge(nodes, "k6b", "a6b", a.key, a.key)
    kit.converge(nodes, "w6b", "pub2-after-its-snapshot", pub.key, pub.key)
    require({device.name: boots(device) for device in nodes} == starts,
            f"a node started again after the snapshot of the second publisher device: {starts!r}")
    print(f"8e. after the second open in one process: the second publisher device published snapshot "
          f"{taken['seq']} over {taken.get('streams')} streams and swept ({reclaim!r}); member A proposed and "
          "was decided; every node holds both, and none started again", flush=True)
    return {"seq": taken["seq"], "streams": taken.get("streams"), "sweep": reclaim}
