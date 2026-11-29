"""Step 8 of shared_database_proof.py: the owner's one snapshot, the sweep, and the restores it serves.

The publisher takes a snapshot of the shared database and sweeps the relay
(`lastdb backup snapshot --database` and `lastdb backup reclaim --database`, the
personal commands). The relay then drops every entry the snapshot covers. Three
devices that need those entries restore from the snapshot and read on:

- member C, stopped before the sweep, reads behind what the relay kept (HTTP 410);
- a third publisher device that joins by `databaseId` after the sweep;
- a new member D that accepts the link after the sweep, then proposes.

Each one reports the snapshot it installed in `log-sync/<db>/snapshot-known.json`
and converges with every other node.
"""
import json
import os
import subprocess
import time

from record_runs import require
import v1_records as v1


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
    kit.converge((d,), "s3", "from-pub3", pub.key, pub.key)
    installed(d, kit, seq)
    kit.converge((d,), "s4", "after-grant", pub.key, pub.key)
    kit.proposals["d-create-k4"] = (d, d.propose("create", "k4", {"id": "k4", "note": "d4"}, {"type": "absent"}))
    kit.settle({"d-create-k4": kit.proposals["d-create-k4"]}, {"d-create-k4": "published"})
    kit.converge(nodes + (pub3, d), "k4", "d4", d.key, d.key)
    print("8d. a new member restored from the snapshot, proposed, and every node holds its record", flush=True)
    return {"snapshot_seq": seq, "streams": taken["streams"], "snapshot": snapshot, "reclaim": reclaim}
