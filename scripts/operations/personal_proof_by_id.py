"""Step 24 of the personal database proof: a lost home is rebuilt from the phrase, by database id.

Device A holds the default database and one shared database that it made (a whole-database share,
`/api/databases`). Each has records, a snapshot and records after the snapshot. Device Y is a new home made
by ONE restore call that names the shared id (the default database is always restored) and gives only the recovery phrase and the relay. It is the same
call and the same code for each database, and it returns each one with its records:

    - both databases are open on Y, and each reports the snapshot it installed and replays the tail;
    - Y reads every record of both databases, equal to A;
    - Y signs a new record in the shared database, and A reads it (Y owns the database as A does);
    - the grant A signed before the loss is in the restored database, and Y can still grant. Links of both
      the shared and default databases are 200 on Y: no row keeps a sharing spec and there is no default-DB
      exemption, so what the signed grants let Y's key do there decides it, as on A. A new device R accepts
      the link Y made, Y grants it read, and R reads every record of the shared database;
    - a restore that names a database the relay holds nothing of, such as one another node shared with
      this one, is refused with the cause and leaves no home.

A relay and homes of their own, so that no other step counts these entries.
"""
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

from v1_records import contract  # noqa: E402
from harness import send_unix_request
from personal_proof_cleanup import cleanup_owned
from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import FIELDS, Device, Relay, create, require, wait
from record_runs import definition, system_seed

APP = "byidproof"
HOUR_MS = 3_600_000
SHARED = "proofmarkerbyid"
NOT_HELD = "the relay holds no database"
SYNTHETIC_DEV_CLOUD_API = "https://dev-proof.invalid"
SYNTHETIC_DEV_ENV_JSON = json.dumps({"cloud_api": SYNTHETIC_DEV_CLOUD_API})


def save_synthetic_credentials(device):
    """Give a disposable reference-relay home saved DEV state without enrolling an account."""
    node = device.node
    require(isinstance(device.relay, Relay) and node.environment.get("LASTDB_RELAY_URL") == device.relay.url
            and node.environment.get("LASTDB_DEV_ENVIRONMENTS_JSON") == SYNTHETIC_DEV_ENV_JSON,
            "synthetic credentials require the local reference relay and isolated DEV configuration")
    require(node.home == node.root / "home" and not node.home.is_symlink(),
            "synthetic credentials require the device's own temporary home")
    body = {"api_url": SYNTHETIC_DEV_CLOUD_API,
            "api_key": "ldc_" + secrets.token_hex(24)}
    with os.fdopen(os.open(node.home / "cloud-credentials.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as handle:
        json.dump(body, handle)


def credentials(device, app_api_version=contract.APP_API_VERSION):
    """Saved credentials make the grant and link routes available. No cloud call is made.

    `app_api_version` None registers the app as a build before app API 2 does (no version)."""
    save_synthetic_credentials(device)
    version = {} if app_api_version is None else {"app_api_version": app_api_version}
    device.node.call("/api/apps/register", {**version, "app": APP, "access": {"read": [SHARED], "write": [SHARED], "extensions": ["databases"]}})


def act(device, expect=200, **body):
    """One call of the `databases` extension on the app socket. The reply, after the status is checked."""
    status, raw, *_ = send_unix_request(Path(device.node.socket).with_name("apps.sock"), "POST", "/app/x/databases", body,
                                        {"Content-Type": "application/json", "X-LastDB-App": APP})
    require(status == expect, f"{device.name} {body.get('action')}: HTTP {status} {raw[:300]!r}, expected {expect}")
    return json.loads(raw) if raw else {}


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
    result = subprocess.run([str(device.cli), "cloud", "snapshot", "--database", database, "--wait"],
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


def reads(device, database, expected):
    """True when `device` reads every record of `database`, equal to `expected`. False while it cannot read yet."""
    try:
        return device.records(SHARED, database) == expected
    except RuntimeError:
        return False


def prove_restore_by_id(args):
    out = args.output
    root = out / "relay-by-id"
    root.mkdir()
    relay = Relay(Path(args.relay_bin), root)
    a, y, r = (Device(name, args, out, relay) for name in ("device-by-id-a", "device-by-id-y", "device-by-id-r"))
    for device in (a, y, r):
        device.node.environment["LASTDB_DEV_ENVIRONMENTS_JSON"] = SYNTHETIC_DEV_ENV_JSON
    try:
        relay.start()
        phrase = a.init()
        a.start()
        credentials(a)
        shared = a.node.call("/api/databases", {"name": "by-id-circle"})[0]["database"]["id"]
        require(shared != a.database and len(shared) == 64, f"the shared database id is {shared!r}")
        # The grant of the shared database is signed after its snapshot, so its tail holds one entry more.
        for database in (a.database, shared):
            system_seed(a.node, definition(SHARED, "Hash", FIELDS, description_prefix="Personal proof "),
                        database_id=database)
            write_in(a, database, [create(SHARED, f"k{n}", "before") for n in range(6)])
            wait(f"the spool of {database[:12]} to be acknowledged", uploaded(a, database))
            snapshot_of(a, database)
            write_in(a, database, [create(SHARED, f"t{n}", "after") for n in range(3)])
            wait(f"the spool of {database[:12]} to be acknowledged after the snapshot", uploaded(a, database))
        before = secrets.token_hex(32)
        act(a, action="grant", database=shared, grantee=before, role="read", until_ms=int(time.time() * 1000) + HOUR_MS)
        require(act(a, action="share_link", database=shared).get("link"), "A made no link of its shared database")
        wait("the grant to be acknowledged", uploaded(a, shared))
        expected = {database: a.records(SHARED, database) for database in (a.database, shared)}
        require(all(len(records) == 9 for records in expected.values()), f"A holds {expected!r}")

        # One call, one path, both databases: the home is rebuilt from the phrase alone.
        restored = y.restore(phrase, (shared,))
        found = {one["database"]: one for one in restored["databases"]}
        require(sorted(found) == sorted((a.database, shared)), f"the restore named {sorted(found)!r}")
        for database, one in found.items():
            require(one["snapshot"] is not None and one["replayed"] == (4 if database == shared else 3),
                    f"{database[:12]}: the restore did not install a snapshot and replay its tail: {one!r}")
        y.start()
        credentials(y)
        wait("Y to hold the records of both databases",
             lambda: all(y.records(SHARED, database) == expected[database] for database in expected))
        rows = y.node.call("/api/databases")[0]["databases"]
        require({row["id"] for row in rows} == set(expected), f"Y lists {[row['id'] for row in rows]!r}")

        # Y owns the shared database as A does: what it writes there reaches A.
        write_in(y, shared, [create(SHARED, "from-y", "restored")])
        wait("A to read the record Y wrote in the shared database",
             lambda: "pdp-key-from-y" in a.records(SHARED, shared))
        require(a.records(SHARED, shared)["pdp-key-from-y"]["note"].endswith("restored"), "A read another value")

        # The grant signed before the loss is in the restored database; the owner can still grant, and can
        # make a link: no row keeps a sharing spec, so the grants decide, as they do on A.
        held = act(y, action="grants", database=shared)["members"]
        require(any(member["signer"] == before for member in held), f"the grant before the loss is gone: {held!r}")
        act(y, action="grant", database=shared, grantee=secrets.token_hex(32), role="read",
            until_ms=int(time.time() * 1000) + HOUR_MS)
        link = act(y, action="share_link", database=shared).get("link")
        require(link, "Y, which signed the birth of the restored database, made no link of it")
        personal_link = act(y, action="share_link", database=y.database).get("link")
        require(personal_link, "Y, which owns the default database, made no link of it")
        # A new device accepts the link Y made, Y grants it read, and it reads the restored database.
        r.init()
        r.start()
        credentials(r)
        act(y, action="grant", database=shared, grantee=node_hex(r), role="read",
            until_ms=int(time.time() * 1000) + HOUR_MS)
        wait("the grant of the reader to be acknowledged", uploaded(y, shared))
        act(r, action="accept", link=link, name="by-id-circle")
        # Y wrote one record after the loss, so what R must read is what Y holds now.
        wait("R to read the records of the restored database", lambda: reads(r, shared, y.records(SHARED, shared)))
        refused_restore(a, phrase, root / "refused-home", secrets.token_hex(32))
        print(f"24. one restore call named the default database and a shared one: Y installed both snapshots, "
              f"replayed {sorted(one['replayed'] for one in found.values())} tail entries, holds every record of both, "
              "keeps the grant signed before the loss and can grant; links of both the shared and default databases "
              "are 200 on Y, a new device accepts Y's link and reads every record; "
              "Y's writes in the shared database reach A; a database the relay does not hold is "
              "refused with its cause", flush=True)
        return {"databases": [{key: one[key] for key in ("replayed", "through", "devices")} for one in found.values()]}
    except Exception:
        for device in (a, y, r):
            print(f"{device.name} sync status: {device.sync_status()}", flush=True)
            print("\n".join(device.warnings()), flush=True)
        raise
    finally:
        cleanup_owned((a, y, r), (relay,))
