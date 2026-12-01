"""Step 24 of the personal database proof: a lost home is rebuilt from the phrase, by database id.

Device A holds the default database and one shared database that it made (a whole-database share,
`/api/databases`). Each has records, a snapshot and records after the snapshot. Device Y is a new home made
by ONE restore call that names both ids and gives only the recovery phrase and the relay. It is the same
call and the same code for each database, and it returns each one with its records:

    - both databases are open on Y, and each reports the snapshot it installed and replays the tail;
    - Y reads every record of both databases, equal to A;
    - Y signs a new record in the shared database, and A reads it (Y owns the database as A does);
    - a restore that names a database the relay holds nothing of, such as one another node shared with
      this one, is refused with the cause and leaves no home.

A relay and homes of their own, so that no other step counts these entries.
"""
from pathlib import Path
import secrets
import subprocess

from personal_proof_cleanup import cleanup_owned
from personal_proof_nodes import FIELDS, Device, Relay, create, require, wait
from record_runs import definition, system_seed

SHARED = "proofmarkerbyid"
NOT_HELD = "the relay holds no database"


def uploaded(device, database):
    """Every entry in the spool of `database` is acknowledged by the relay, and there is one."""
    def probe():
        rows = device.node.call("/api/status")[0]["status"]["databases"]["all"]
        row = next((row for row in rows if row["id"] == database and row.get("state") == "open"), None)
        return row is not None and 0 < row["spool_head"] == row["spool_acked"]
    return probe


def snapshot_of(device, database):
    """Ask the daemon for a snapshot of `database` and wait until its entry is on the relay."""
    env = {**device.cli_env(), "LASTDB_SOCKET_PATH": str(device.node.socket), "LASTDB_HOME": str(device.node.home)}
    result = subprocess.run([str(device.cli), "backup", "snapshot", "--database", database, "--wait"],
                            capture_output=True, text=True, timeout=600, check=False, env=env)
    require(result.returncode == 0, f"{device.name}: backup snapshot of {database[:12]} failed: {result.stderr[-500:]}")


def write_in(device, database, items):
    device.write([dict(item, database=database) for item in items])


def refused_restore(device, phrase, destination, database):
    """A restore that names a database the relay holds nothing of fails, says why, and leaves no home."""
    arguments = device.restore_arguments((database,))
    arguments[arguments.index("--into") + 1] = str(destination)
    result = subprocess.run([str(device.cli), *arguments], input=phrase, capture_output=True, text=True,
                            timeout=300, check=False, env=device.cli_env())
    require(result.returncode != 0 and NOT_HELD in result.stderr and database in result.stderr,
            f"a restore of an unknown database did not fail with its cause: {result.returncode} {result.stderr[-600:]!r}")
    require(not destination.exists(), "a refused restore left a home")


def prove_restore_by_id(args):
    out = args.output
    root = out / "relay-by-id"
    root.mkdir()
    relay = Relay(Path(args.relay_bin), root)
    a, y = (Device(name, args, out, relay) for name in ("device-by-id-a", "device-by-id-y"))
    try:
        relay.start()
        phrase = a.init()
        a.start()
        shared = a.node.call("/api/databases", {"name": "by-id-circle", "sharingMode": "whole_database"})[0]["database"]["id"]
        require(shared != a.database and len(shared) == 64, f"the shared database id is {shared!r}")
        for database in (a.database, shared):
            system_seed(a.node, definition(SHARED, "Hash", FIELDS, description_prefix="Personal proof "),
                        database_id=database)
            write_in(a, database, [create(SHARED, f"k{n}", "before") for n in range(6)])
            wait(f"the spool of {database[:12]} to be acknowledged", uploaded(a, database))
            snapshot_of(a, database)
            write_in(a, database, [create(SHARED, f"t{n}", "after") for n in range(3)])
            wait(f"the spool of {database[:12]} to be acknowledged after the snapshot", uploaded(a, database))
        expected = {database: a.records(SHARED, database) for database in (a.database, shared)}
        require(all(len(records) == 9 for records in expected.values()), f"A holds {expected!r}")

        # One call, one path, both databases: the home is rebuilt from the phrase alone.
        restored = y.restore(phrase, (a.database, shared))
        found = {one["database_id"]: one for one in restored["databases"]}
        require(sorted(found) == sorted((a.database, shared)), f"the restore named {sorted(found)!r}")
        for database, one in found.items():
            require(one["snapshot"] is not None and one["replayed"] == 3,
                    f"{database[:12]}: the restore did not install a snapshot and replay its tail: {one!r}")
        y.start()
        wait("Y to hold the records of both databases",
             lambda: all(y.records(SHARED, database) == expected[database] for database in expected))
        rows = y.node.call("/api/databases")[0]["databases"]
        require({row["id"] for row in rows} == set(expected), f"Y lists {[row['id'] for row in rows]!r}")

        # Y owns the shared database as A does: what it writes there reaches A.
        write_in(y, shared, [create(SHARED, "from-y", "restored")])
        wait("A to read the record Y wrote in the shared database",
             lambda: "pdp-key-from-y" in a.records(SHARED, shared))
        require(a.records(SHARED, shared)["pdp-key-from-y"]["note"].endswith("restored"), "A read another value")

        refused_restore(a, phrase, root / "refused-home", secrets.token_hex(32))
        print(f"24. one restore call named the default database and a shared one: Y installed both snapshots, "
              f"replayed {sorted(one['replayed'] for one in found.values())} tail entries, holds every record "
              "of both, and its writes in the shared database reach A; a database the relay does not hold "
              "is refused with its cause", flush=True)
        return {"databases": [{key: one[key] for key in ("replayed", "through", "devices")} for one in found.values()]}
    except Exception:
        for device in (a, y):
            print(f"{device.name} sync status: {device.sync_status()}", flush=True)
            print("\n".join(device.warnings()), flush=True)
        raise
    finally:
        cleanup_owned((a, y), (relay,))
