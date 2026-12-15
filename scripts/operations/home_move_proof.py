#!/usr/bin/env python3
"""Move day, rehearsed: a home of the old protocol moves to the build under test by the one-time copy.

Step 8 of the unified protocol. The source is a published build of the old protocol (home format 16, API 55): the
stable release 0.23.104 that the alpha install runs, or the pinned nightly f42f42d8d that the primary runs. The target
is a fresh home of the build under test with the same `identity.key`. Synthetic data only.

1. The old build makes a home: the personal database (a hash schema with a marked field, a hash+range schema, a
   schema whose records hold files), a second owned database (records and a file), and a third owned database shared
   with a member (a read grant). With `--relay-url` (LastDB Cloud DEV) the old home also backs up to DEV first.
2. `scripts/one-time/strict_move.py` (the move-day command): precheck; a copy without --accept-new-id refuses the
   shared database by name and copies the rest; a copy with it copies the shared one too, prints VERIFIED and writes
   the id map. Every database has a new id; the id map names each old id, new id and the member with its role.
3. A second copy writes nothing and keeps every new id. `verify` prints VERIFIED; no record's authors change.
4. The new node restarts on the copied home. This script reads every record of every database by key on both nodes,
   by its own reads, and compares them (fields, file, authors).
4b. Apps are pointed at the new ids (`strict_move.py apps --id-map`). A synthetic apps folder holds the old ids where
   apps keep them: LastDB's per-database app data folders (`<app>/data/databases/<id>`), an app settings file, and a
   file inside a per-database folder; the personal database holds an app record that names an old id. The step renames
   the per-database folders and lists the file and the record; the synthetic app rewrites its own file and record from
   the id map; the step run again finds no old id, and each place names the new id.
5. The new home connects to a relay (a reference relay, or LastDB Cloud DEV) and publishes the first snapshot of
   each database under its new id. A fresh home of the build under test restores all of them from the recovery
   phrase alone and equals the new home. On a reference relay, the relay holds nothing under an old id.
   On DEV, a fresh home of the OLD build restores the old backup from the phrase after the move and equals the old
   home: the old backup is untouched.

This script starts programs, calls their routes and commands, and compares what they answer and print. It reads and
writes no format bytes.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release"), str(_OPS.parent / "lib")]
import app_namespace  # noqa: E402
from harness import append_step_summary, send_unix_request  # noqa: E402
from personal_proof_nodes import DeployedRelay, Device, Relay, require, wait  # noqa: E402
from previous_build import PreviousBuildNode  # noqa: E402
from shared_proof_relay import enroll_publisher  # noqa: E402
import home_copy_proof  # noqa: E402
import upgrade_proof  # noqa: E402
from upgrade_stable import fetch_stable  # noqa: E402
from pinned_home_proof import PIN  # noqa: E402
import v1_records as v1  # noqa: E402

ONE_TIME = Path(__file__).resolve().parents[1] / "one-time"
STABLE_TAG = "v0.23.104"
EXTRA, SHARED = "move-extra", "move-shared"
APP = "moveproof"
SYNTHETIC_DEV_ENV = json.dumps({"cloud_api": "https://dev-proof.invalid"})


def fetch_source(which, work):
    if which == "stable":
        return fetch_stable(work, tag=STABLE_TAG)
    found = upgrade_proof.fetch_release(work, PIN["tag"])
    require(found["source_git_oid"] == PIN["source"], f"{PIN['tag']} is not the pin")
    return found


def write_file(media, name, size):
    path = media / name
    path.write_bytes(os.urandom(size))
    return {"path": str(path), "name": name, "media_type": "application/octet-stream"}


def seed(node, media, database=None, items=150, ranged=60, docs=4):
    """Schemas of three shapes in one database. Returns {schema: record count}."""
    marks = {"tag": {"alternate_key": True}}
    home_copy_proof.declare(node, APP, "Item", ["id", "title", "tag"], marks, database=database)
    home_copy_proof.declare(node, APP, "Ranged", ["id", "title", "tag"], marks, hash_range=True, database=database)
    home_copy_proof.declare(node, APP, "Doc", ["id", "tag"], database=database)
    prefix = (database or "personal")[:6]
    for start in range(0, items, 50):
        v1.write_items(node, [v1.create_item(f"{APP}/Item", {"hash": f"i{n:04d}"},
                                             {"id": f"i{n}", "title": f"{prefix} item {n}", "tag": f"t{n % 7}"},
                                             database=database) for n in range(start, min(start + 50, items))])
    if ranged:
        v1.write_items(node, [v1.create_item(f"{APP}/Ranged", {"hash": f"h{n % 12:02d}", "range": f"r{n:03d}"},
                                             {"id": f"h{n}", "title": f"ranged {n}", "tag": "x"}, database=database)
                              for n in range(ranged)])
    for n in range(docs):
        v1.write_items(node, [v1.create_item(f"{APP}/Doc", {"hash": f"d{n}"}, {"id": f"d{n}", "tag": "f"}, database=database,
                                             file=write_file(media, f"{prefix}-doc-{n}.bin", 20_000 + n))])
    return {f"{APP}/Item": items, f"{APP}/Ranged": ranged, f"{APP}/Doc": docs}


def app_call(device, path, body):
    """One call on the app socket in the namespace the node speaks (`/v1/` for the old build)."""
    wire = app_namespace.wire_path(path, device.node.app_api_version)
    status, raw, *_ = send_unix_request(Path(device.node.socket).with_name("apps.sock"), "POST", wire, body,
                                        {"Content-Type": "application/json", "X-LastDB-App": APP},
                                        contract_check=False)
    require(status == 200, f"{device.name} {wire} {body.get('action')}: HTTP {status} {raw[:300]!r}")
    return json.loads(raw) if raw else {}


def share(device, database):
    """A read grant to a member key on `database`, signed by the old home. Returns the member key."""
    credentials = device.node.home / "cloud-credentials.json"
    if not credentials.exists():
        with os.fdopen(os.open(credentials, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as handle:
            json.dump({"api_url": "https://dev-proof.invalid", "api_key": "ldc_" + secrets.token_hex(24)}, handle)
    device.node.call("/api/apps/register", {"app": APP, "access": {"read": [APP], "write": [APP], "extensions": ["databases"]}})
    member = secrets.token_hex(32)
    app_call(device, "/app/x/databases", {"action": "grant", "database": database, "grantee": member, "role": "read",
                                          "until_ms": int(time.time() * 1000) + 6 * 3_600_000})
    held = app_call(device, "/app/x/databases", {"action": "grants", "database": database}).get("members") or []
    require(any(m.get("nodeKey") == member for m in held), f"the old home does not list the member: {held!r}")
    return member


def databases(node):
    """{name: id} of the owned databases, the personal one as `(default)`."""
    found = {}
    for row in node.call("/api/databases")[0]["databases"]:
        if row.get("publisher"):
            continue
        found["(default)" if row.get("default") else row.get("name")] = row["id"]
    return found


def schemas(node, database):
    path = "/api/schemas" if database is None else f"/api/databases/{database}/schemas"
    return sorted(r["name"] for r in node.call(path)[0]["schemas"] if r["name"].startswith(f"{APP}/"))


def contents(node, database, files):
    """Every record of every proof schema of one database, read by key: {(schema, key): (fields, file bytes, authors)}."""
    found = {}
    for schema in schemas(node, database):
        keys, cursor = [], None
        while True:
            page = v1.read_items(node, [v1.key_list(schema, limit=200, cursor=cursor, database=database)])[0]
            keys += [(k["hash"], k.get("range") or None) for k in page["keys"]]
            cursor = page.get("next_cursor")
            if not cursor:
                break
        folder = Path(tempfile.mkdtemp(prefix="move-read-", dir=files))
        named = {} if database is None else {"database": database}
        reads = [v1.point(schema, {"hash": h, **({"range": r} if r else {})}, file=True, file_dir=str(folder), **named)
                 for h, r in keys]
        for (h, r), page in zip(keys, v1.read_all(node, reads)):
            require(len(page["records"]) == 1, f"{schema} {h} {r}: {len(page['records'])} records")
            row = page["records"][0]
            path = (row.get("file") or {}).get("path")
            data = Path(path).read_bytes() if path else None
            found[(schema, h, r)] = (row["record"], data, row.get("created_by"), row.get("updated_by"))
        shutil.rmtree(folder, ignore_errors=True)
    return found


def equal_homes(old, new, old_ids, new_ids, files, what):
    """Read every record of every database on both nodes and compare. Returns counts."""
    counts = {"databases": 0, "schemas": 0, "records": 0, "files": 0}
    for name, old_id in old_ids.items():
        a = contents(old, None if name == "(default)" else old_id, files)
        b = contents(new, None if name == "(default)" else new_ids[name], files)
        require(set(a) == set(b), f"{what}: {name}: keys differ ({len(a)} vs {len(b)})")
        for key in a:
            require(a[key] == b[key], f"{what}: {name} {key}: differs")
        counts["databases"] += 1
        counts["schemas"] += len({k[0] for k in a})
        counts["records"] += len(a)
        counts["files"] += sum(1 for v in a.values() if v[1] is not None)
    return counts


def move(args, mode, source, target, work, *extra):
    command = [sys.executable, str(ONE_TIME / "strict_move.py"), mode, "--source-socket", str(source.node.socket),
               "--target-socket", str(target.node.socket), *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(f"$ strict_move.py {mode} {' '.join(extra)} -> exit {done.returncode}\n{done.stdout}{done.stderr}", flush=True)
    return done


def apps_step(args, old, new, work, id_map, *extra):
    done = move(args, "apps", old, new, work, "--apps-root", str(work / "apps"), "--id-map", str(id_map),
                "--report", str(work / "apps.json"), *extra)
    require(done.returncode == 0, f"the apps step failed: {done.stdout[-600:]}")
    return json.loads((work / "apps.json").read_text())["repoint"], done.stdout


def repoint_apps(args, old, new, work, id_map, old_ids, new_ids):
    """Step 4b: a synthetic apps folder and an app record hold old ids; after the apps step and the app's own rewrite,
    each names the new id."""
    data = work / "apps" / APP / "data"
    scopes = data / "databases"
    for path in (scopes / old_ids[EXTRA], scopes / new_ids[EXTRA] / "tmp", scopes / old_ids[SHARED], work / "apps" / "other" / "data"):
        path.mkdir(mode=0o700, parents=True)
    (scopes / old_ids[EXTRA] / "canvas.json").write_text(json.dumps({"name": EXTRA}))
    (scopes / old_ids[SHARED] / "invite.json").write_text(json.dumps({"databaseId": old_ids[SHARED]}))
    (data / "settings.json").write_text(json.dumps({"database_id": old_ids["(default)"]}))
    (work / "apps" / "other" / "data" / "notes.txt").write_text("no database id here")
    planned, _ = apps_step(args, old, new, work, id_map, "--check", "--target-socket", str(new.node.socket))
    require(sorted(r["database"] for r in planned["moved_folders"]) == sorted([EXTRA, SHARED])
            and not any(r.get("done") for r in planned["moved_folders"]) and (scopes / old_ids[EXTRA]).is_dir(),
            f"--check: {planned['moved_folders']!r}")
    records = [(r["schema"], r["field"], r["names_old_id_of"], r["count"]) for r in planned["records"]]
    require(records == [(f"{APP}/Link", "database_id", EXTRA, 1)], f"--check found records {records!r}")
    found = sorted((Path(f["path"]).name, f["old_id"]) for f in planned["files"])
    require(found == sorted([("settings.json", old_ids["(default)"]), ("invite.json", old_ids[SHARED])]),
            f"--check found files {found!r}")
    done, _ = apps_step(args, old, new, work, id_map, "--target-socket", str(new.node.socket))
    require(all(r.get("done") for r in done["moved_folders"]) and len(done["moved_folders"]) == 2, f"{done['moved_folders']!r}")
    require(not (scopes / old_ids[EXTRA]).exists() and not (scopes / old_ids[SHARED]).exists()
            and json.loads((scopes / new_ids[EXTRA] / "canvas.json").read_text()) == {"name": EXTRA},
            f"the per-database folders were not renamed: {sorted(os.listdir(scopes))}")
    # The synthetic app's own one-time step: it rewrites its file and its record from the id map.
    mapped = {e["old_id"]: e["new_id"] for e in json.loads(id_map.read_text())["databases"]}
    for path in (data / "settings.json", scopes / new_ids[SHARED] / "invite.json"):
        path.write_text(json.dumps({k: mapped.get(v, v) for k, v in json.loads(path.read_text()).items()}))
    held = v1.read_items(new.node, [v1.point(f"{APP}/Link", {"hash": "link"})])[0]["records"][0]["record"]
    v1.commit(new.node, [v1.replace_item(f"{APP}/Link", {"hash": "link"}, {**held, "database_id": mapped[held["database_id"]]})])
    left, stdout = apps_step(args, old, new, work, id_map, "--check", "--target-socket", str(new.node.socket))
    require(not left["moved_folders"] and not left["files"] and not left["records"] and "nothing left to point" in stdout,
            f"after the apps step and the app's rewrite an old id is left: {left!r}")
    now = {
        "settings.json": json.loads((data / "settings.json").read_text())["database_id"] == new_ids["(default)"],
        "invite.json": json.loads((scopes / new_ids[SHARED] / "invite.json").read_text())["databaseId"] == new_ids[SHARED],
        f"{APP}/Link": v1.read_items(new.node, [v1.point(f"{APP}/Link", {"hash": "link"})])[0]["records"][0]["record"]
        ["database_id"] == new_ids[EXTRA],
        f"databases/{EXTRA}": (scopes / new_ids[EXTRA] / "canvas.json").is_file(),
        f"databases/{SHARED}": (scopes / new_ids[SHARED] / "invite.json").is_file(),
    }
    require(all(now.values()), f"a place does not name the new id: {now!r}")
    print(f"4b. apps pointed at the new ids: 2 per-database app folders renamed; the apps step listed 2 files and 1 "
          f"record holding old ids; after the app's own rewrite it read {left['records_read']} records and 0 files or "
          f"records hold an old id; each place names the new id: {sorted(now)}", flush=True)
    return {"folders_moved": 2, "listed_files": 2, "listed_records": 1, "records_read": left["records_read"],
            "names_new_id": sorted(now)}


def snapshot(device, database=None):
    named = ["--database", database] if database else []
    report = device.run(["cloud", "snapshot", *named, "--wait"],
                        env={"LASTDB_SOCKET_PATH": str(device.node.socket), "LASTDB_HOME": str(device.node.home)})
    require(isinstance(report.get("seq"), int), f"{device.name}: snapshot {database}: {report!r}")
    return report


def prove(args, relay, out, work):
    previous = fetch_source(args.source, work / "builds")
    print(f"0. the old build: {previous['tag']} ({previous['version']}, commit {previous['source_git_oid'][:12]})", flush=True)
    old_args = argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]), revision=previous["source_git_oid"],
                                  version_marker=previous["version"])
    old_relay = relay if relay.deployed else argparse.Namespace(url=DeployedRelay.OFFLINE_URL)
    old = Device("old-home", old_args, out, old_relay, node_class=PreviousBuildNode)
    new = Device("new-home", args, out, relay)
    restored = Device("restored-new", args, out, relay)
    devices = [old, new, restored]
    if not relay.deployed:
        for device in devices:
            device.node.environment["LASTDB_DEV_ENVIRONMENTS_JSON"] = SYNTHETIC_DEV_ENV
    report = {"source": previous["tag"]}
    phrase = old.init()
    old.start()
    require(old.node.api_version == 55, f"the old build speaks API {old.node.api_version}, not 55")
    if relay.deployed:
        enroll_publisher(old)
    media = work / "media"
    media.mkdir(mode=0o700)
    seeded = {"(default)": seed(old.node, media)}
    for name, size in ((EXTRA, 40), (SHARED, 10)):
        made = old.node.call("/api/databases", {"name": name})[0]["database"]["id"]
        seeded[name] = seed(old.node, media, database=made, items=size, ranged=8 if name == EXTRA else 0, docs=2 if name == EXTRA else 1)
    old_ids = databases(old.node)
    # An app record that names a database by id, as People's circles and bindings do.
    home_copy_proof.declare(old.node, APP, "Link", ["id", "database_id"])
    v1.write_items(old.node, [v1.create_item(f"{APP}/Link", {"hash": "link"}, {"id": "link", "database_id": old_ids[EXTRA]})])
    seeded["(default)"][f"{APP}/Link"] = 1
    member = share(old, old_ids[SHARED])
    total = sum(sum(v.values()) for v in seeded.values())
    print(f"1. the old home holds {total} records in {sum(len(v) for v in seeded.values())} schemas of 3 databases "
          f"{ {k: v[:12] for k, v in old_ids.items()} }; {SHARED} is shared with member {member[:12]} (read)", flush=True)
    old_backup = None
    if relay.deployed:
        wait("the old home to upload", old.synced_up, seconds=600)
        old_backup = old.snapshot_now()
        print(f"1b. the old home backed up to DEV with the old protocol: snapshot {old_backup.get('snapshot_seq')}", flush=True)

    # 2. The new home: the same identity, a fresh home of the build under test, no relay while it is filled.
    new.node.home.mkdir(mode=0o700)
    shutil.copy2(old.node.home / "identity.key", new.node.home / "identity.key")
    os.chmod(new.node.home / "identity.key", 0o600)
    url = new.node.environment.pop("LASTDB_RELAY_URL")
    new.start()
    files, id_map = work / "copied-files", work / "home-move.id-map.json"
    require(move(args, "precheck", old, new, work).returncode == 0, "precheck failed")
    refused = move(args, "copy", old, new, work, "--files-dir", str(files), "--id-map", str(id_map))
    require(refused.returncode == 1 and f"FAILED database {SHARED}" in refused.stdout and "has members" in refused.stdout
            and member[:12] in refused.stdout, "the shared database was not refused by name with its member")
    held = databases(new.node)
    require(EXTRA in held and SHARED not in held, f"after the refused copy the new home holds {sorted(held)}")
    copied = move(args, "copy", old, new, work, "--files-dir", str(files), "--id-map", str(id_map), "--accept-new-id",
                  "--report", str(work / "copy.json"))
    require(copied.returncode == 0 and "VERIFIED:" in copied.stdout and "NOT VERIFIED" not in copied.stdout,
            "the copy did not verify")
    mapped = json.loads(id_map.read_text())
    entries = {e["name"]: e for e in mapped["databases"]}
    new_ids = databases(new.node)
    require(set(entries) == set(old_ids) == set(new_ids), f"id map {sorted(entries)}, old {sorted(old_ids)}, new {sorted(new_ids)}")
    for name, entry in entries.items():
        require(entry["old_id"] == old_ids[name] and entry["new_id"] == new_ids[name] and entry["old_id"] != entry["new_id"],
                f"{name}: id map {entry!r}, old {old_ids[name]}, new {new_ids[name]}")
    require([m["node_key"] for m in entries[SHARED]["members"]] == [member] and entries[SHARED]["members"][0]["role"] == "read",
            f"the id map does not name the member and its role: {entries[SHARED]!r}")
    report["id_map"] = {name: {"old": e["old_id"], "new": e["new_id"]} for name, e in entries.items()}
    print(f"2. copied; every database has a new id: "
          f"{ {n: e['old_id'][:12] + ' -> ' + e['new_id'][:12] for n, e in entries.items()} }; the id map names "
          f"member {member[:12]} (read) of {SHARED}", flush=True)

    # 3. Again: nothing to write, the same ids. Verify on its own.
    again = move(args, "copy", old, new, work, "--files-dir", str(files), "--id-map", str(id_map), "--accept-new-id",
                 "--report", str(work / "again.json"))
    require(again.returncode == 0 and json.loads((work / "again.json").read_text())["records_copied"] == 0,
            "a second copy wrote records")
    require({e["name"]: e["new_id"] for e in json.loads(id_map.read_text())["databases"]} == new_ids,
            "a second copy changed a new id")
    checked = move(args, "verify", old, new, work, "--report", str(work / "verify.json"))
    require(checked.returncode == 0 and "VERIFIED:" in checked.stdout, "verify did not pass")
    verified = json.loads((work / "verify.json").read_text())["verified"]
    require(verified["records"] == total and verified["authors_now_owner"] == 0 and verified["files"] == 7,
            f"verify counted {verified!r}, expected {total} records, 7 files, no author changed")
    report["verified"] = verified
    print(f"3. a second copy wrote nothing and kept every id; verify: {json.dumps(verified, sort_keys=True)}", flush=True)

    # 4. The new node restarts on the copied home; this script reads everything back by key on both nodes.
    new.stop()
    new.start()
    counts = equal_homes(old.node, new.node, old_ids, new_ids, work, "after a restart")
    report["read_back"] = counts
    print(f"4. the new node restarted on the copied home; every record read by key equals the old node's: {counts}", flush=True)
    report["apps"] = repoint_apps(args, old, new, work, id_map, old_ids, new_ids)

    # 5. The new home connects and publishes a first snapshot of each database under its new id.
    new.stop()
    new.node.environment["LASTDB_RELAY_URL"] = url
    new.start()
    if relay.deployed:
        enroll_publisher(new)
    published = {}
    for name, new_id in new_ids.items():
        published[name] = snapshot(new, None if name == "(default)" else new_id)["seq"]
    report["published"] = published
    print(f"5. the new home connected to {'LastDB Cloud DEV' if relay.deployed else 'a reference relay'} and published a "
          f"first snapshot of every database under its new id: {published}", flush=True)
    if not relay.deployed:
        left = [n for n, i in old_ids.items() if (relay.data / "logs" / i).exists()]
        require(not left, f"the relay holds something under an old id: {left}")
    restored.restore(phrase, databases=tuple(i for n, i in new_ids.items() if n != "(default)"))
    restored.start()
    held = databases(restored.node)
    require(set(new_ids.values()) <= set(held.values()), f"the restored home holds {held}, not every new id {new_ids}")
    again_counts = equal_homes(new.node, restored.node, new_ids, new_ids, work, "restore of the new backup")
    print(f"6. a fresh home restored the new backup from the recovery phrase alone and equals the new home: {again_counts}",
          flush=True)
    if relay.deployed:
        from_old = Device("restored-old", old_args, out, relay, node_class=PreviousBuildNode)
        devices.append(from_old)
        from_old.restore(phrase)
        from_old.start()
        untouched = equal_homes(old.node, from_old.node, {"(default)": old_ids["(default)"]}, {"(default)": old_ids["(default)"]},
                                work, "restore of the old backup")
        report["old_backup"] = untouched
        print(f"7. after the move a fresh home of the old build restored the OLD backup from DEV and equals the old home: "
              f"the old backup is untouched: {untouched}", flush=True)
    return report, devices


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--source", choices=("stable", "pinned"), default="stable")
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--relay-bin", help="run a reference_relay of this binary")
    where.add_argument("--relay-url", help="LastDB Cloud DEV, through its routes only")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("this proof runs only on an isolated CI runner")
    args.output.mkdir(parents=True, exist_ok=True)
    relay = DeployedRelay(args.relay_url) if args.relay_url else Relay(Path(args.relay_bin), args.output)
    if not relay.deployed:
        relay.start()
    work = Path(tempfile.mkdtemp(prefix="home-move-"))
    devices = []
    try:
        report, devices = prove(args, relay, args.output, work)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
        where = "LastDB Cloud DEV" if relay.deployed else "a reference relay"
        line = f"Home move proof passed ({report['source']} to the build under test, against {where})"
        print(line, flush=True)
        append_step_summary(f"## {line}\n```json\n{json.dumps(report, indent=1)}\n```\n")
        if relay.deployed:
            from pause_resume_relay import sweep
            sweep(devices[1])
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        print(f"FAILED: {error}", file=sys.stderr)
        for device in devices:
            print(f"{device.name}:", file=sys.stderr)
            print("\n".join(device.warnings()), file=sys.stderr)
        raise SystemExit(1) from error
    finally:
        for device in devices:
            try:
                device.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{device.name}: cleanup failed: {error}", file=sys.stderr)
        if not relay.deployed:
            relay.stop()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
