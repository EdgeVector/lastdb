#!/usr/bin/env python3
"""Move day, rehearsed: a home of the old protocol moves to the build under test by the one-time copy.

Step 8 of the unified protocol. The source is a published build of the old protocol (home format 16, API 55): the
stable release 0.23.104 that the alpha install runs, or the pinned nightly f42f42d8d that the primary runs. The target
is a fresh home of the build under test with the same `identity.key`. Synthetic data only.

1. The old build makes a home: the personal database (a hash schema with a marked field, a hash+range schema, a
   schema whose records hold files), a second owned database (records and a file), and a third owned database shared
   with a member (a read grant). With `--relay-url` (LastDB Cloud DEV) the old home also backs up to DEV first.
2. `scripts/one-time/strict_move.py` (the move-day command): precheck; a copy without --accept-new-id refuses the
   shared database by name and its dependent bindings; a copy with it copies the shared one too, prints VERIFIED and writes
   the id map. Every database has a new id; the id map names each old id, new id and the member with its role.
3. A second copy writes nothing and keeps every new id. `verify` prints VERIFIED; no record's authors change.
4. The new node restarts on the copied home. This script reads every record of every database by key on both nodes,
   by its own reads. It checks definitions, alternate keys, People bindings, authors and both kinds of file.
5. The new home connects to a relay (a reference relay, or LastDB Cloud DEV) and publishes the first snapshot of
   each database under its new id. A fresh home of the build under test restores all of them from the recovery
   phrase alone and equals the new home. On a reference relay, the relay holds nothing under an old id.
   On DEV, a fresh home of the OLD build restores the old backup from the phrase after the move and equals the old
   home: the old backup is untouched.

With `--cloud prod` (lastdb-infra `prod-move-rehearsal.yml`) the relay is LastDB Cloud PROD and the old home never
connects (no steps 1b and 7). The new home reconnects to a synthetic account provisioned before copying (PROD
takes writes only from a paid account). Step 8 erases every database of the run (`database/reset`) and reads back that
the relay holds nothing of them. The PROD part is `home_move_prod.py`.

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
from shared_proof_relay import enroll_publisher, require_dev_account_scope  # noqa: E402
import home_copy_proof  # noqa: E402
from home_move_contents import APP, EXTRA, SHARED, check_author_reassignment, equal_homes, seed_people  # noqa: E402
import home_move_prod  # noqa: E402
import upgrade_proof  # noqa: E402
from upgrade_stable import fetch_stable  # noqa: E402
from pinned_home_proof import PIN  # noqa: E402
import v1_records as v1  # noqa: E402

ONE_TIME = Path(__file__).resolve().parents[1] / "one-time"
STABLE_TAG = "v0.23.104"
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
    inline = write_file(media, f"{prefix}-inline.bin", 1024)
    v1.write_items(node, [v1.contract.write_create(f"{APP}/Doc", v1.contract.key("inline"),
                                                  {"id": "inline", "tag": "i"}, database=database, inline_file=inline)])
    return {f"{APP}/Item": items, f"{APP}/Ranged": ranged, f"{APP}/Doc": docs + 1}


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


def move(args, mode, source, target, work, *extra):
    command = [sys.executable, str(ONE_TIME / "strict_move.py"), mode, "--source-socket", str(source.node.socket),
               "--target-socket", str(target.node.socket), *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(f"$ strict_move.py {mode} {' '.join(extra)} -> exit {done.returncode}\n{done.stdout}{done.stderr}", flush=True)
    return done


def snapshot(device, database=None):
    named = ["--database", database] if database else []
    report = device.run(["cloud", "snapshot", *named, "--wait"],
                        env={"LASTDB_SOCKET_PATH": str(device.node.socket), "LASTDB_HOME": str(device.node.home)})
    require(isinstance(report.get("seq"), int), f"{device.name}: snapshot {database}: {report!r}")
    return report


def cloud_name(args, relay):
    return f"LastDB Cloud {args.cloud.upper()}" if relay.deployed else "a reference relay"


def prove(args, relay, out, work, run):
    previous = fetch_source(args.source, work / "builds")
    print(f"0. the old build: {previous['tag']} ({previous['version']}, commit {previous['source_git_oid'][:12]})", flush=True)
    old_args = argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]), revision=previous["source_git_oid"],
                                  version_marker=previous["version"])
    old_online = relay.deployed and args.cloud == "dev"  # on PROD the old home never connects
    old_relay = relay if old_online else argparse.Namespace(url=DeployedRelay.OFFLINE_URL)
    old = Device("old-home", old_args, out, old_relay, node_class=PreviousBuildNode)
    new = Device("new-home", args, out, relay)
    restored = Device("restored-new", args, out, relay)
    devices = [old, new, restored]
    run["devices"] = devices
    if not relay.deployed or args.cloud == "prod":
        for device in devices:
            device.node.environment["LASTDB_DEV_ENVIRONMENTS_JSON"] = SYNTHETIC_DEV_ENV
    report = {"source": previous["tag"], "revision": args.revision, "version": args.version_marker, "cloud": cloud_name(args, relay)}
    report["offline_author_check"] = check_author_reassignment(previous, args, work)
    phrase = old.init()
    old.start()
    require(old.node.api_version == 55, f"the old build speaks API {old.node.api_version}, not 55")
    if old_online:
        enroll_publisher(old)
    media = work / "media"
    media.mkdir(mode=0o700)
    seeded = {"(default)": seed(old.node, media)}
    for name, size in ((EXTRA, 40), (SHARED, 10)):
        made = old.node.call("/api/databases", {"name": name})[0]["database"]["id"]
        seeded[name] = seed(old.node, media, database=made, items=size, ranged=8 if name == EXTRA else 0, docs=2 if name == EXTRA else 1)
    old_ids = databases(old.node)
    seeded["(default)"].update(seed_people(old.node, old_ids))
    member = share(old, old_ids[SHARED])
    total = sum(sum(v.values()) for v in seeded.values())
    print(f"1. the old home holds {total} records in {sum(len(v) for v in seeded.values())} schemas of 3 databases "
          f"{ {k: v[:12] for k, v in old_ids.items()} }; {SHARED} is shared with member {member[:12]} (read)", flush=True)
    old_backup = None
    if old_online:
        wait("the old home to upload", old.synced_up, seconds=600)
        old_backup = old.snapshot_now()
        print(f"1b. the old home backed up to DEV with the old protocol: snapshot {old_backup.get('snapshot_seq')}", flush=True)

    existing = home_move_prod.prepare(new, old, args, work) if args.cloud == "prod" else None
    # 2. The new home: the same identity, a fresh home of the build under test, no relay while it is filled.
    new.node.home.mkdir(mode=0o700)
    shutil.copy2(old.node.home / "identity.key", new.node.home / "identity.key")
    os.chmod(new.node.home / "identity.key", 0o600)
    url = new.node.environment.pop("LASTDB_RELAY_URL")
    new.start()
    files, id_map = work / "copied-files", work / "home-move.id-map.json"
    require(move(args, "precheck", old, new, work).returncode == 0, "precheck failed")
    refused = move(args, "copy", old, new, work, "--files-dir", str(files), "--id-map", str(id_map))
    require(refused.returncode == 1 and not id_map.exists() and f"FAILED database {SHARED}" in refused.stdout and "has members" in refused.stdout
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
    run["owner"], run["new_ids"] = new, dict(new_ids)
    (out / "databases.json").write_text(json.dumps({"databases": new_ids}, indent=1))
    require(set(entries) == set(old_ids) == set(new_ids), f"id map {sorted(entries)}, old {sorted(old_ids)}, new {sorted(new_ids)}")
    for name, entry in entries.items():
        require(entry["old_id"] == old_ids[name] and entry["new_id"] == new_ids[name] and entry["old_id"] != entry["new_id"],
                f"{name}: id map {entry!r}, old {old_ids[name]}, new {new_ids[name]}")
    # The one-time id map uses node_key (not the API word signer); see strict_move.py members_of.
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
    expected = {"databases": len(seeded), "schemas": sum(map(len, seeded.values())), "records": total,
                "files": 7, "inline_files": 3}
    require(all(verified[k] == v for k, v in expected.items()) and verified["authors_now_owner"] == 0
            and verified["people_records_relinked"] == 3, f"unexpected verification counts: {verified!r}")
    report["verified"] = verified
    print(f"3. a second copy wrote nothing and kept every id; verify: {json.dumps(verified, sort_keys=True)}", flush=True)

    # 4. The new node restarts on the copied home; this script reads everything back by key on both nodes.
    new.stop()
    new.start()
    counts = equal_homes(old.node, new.node, old_ids, new_ids, work, "after a restart")
    expected["people_records"] = 5
    require(counts == expected, f"unexpected counts after restart: {counts}")
    report["read_back"] = counts
    print(f"4. the new node restarted on the copied home; every record read by key equals the old node's: {counts}", flush=True)

    # 5. The new home connects and publishes a first snapshot of each database under its new id.
    new.stop()
    if existing:
        report.update(home_move_prod.reconnect(new, existing))
        del existing
    else:
        new.node.environment["LASTDB_RELAY_URL"] = url
    new.start()
    if old_online:
        enroll_publisher(new)
    published = {}
    # Snapshot Personal first so its snapshot cannot be required to discover later backups.
    check_owner = not relay.deployed or args.verify_dev_account
    for name, new_id in sorted(new_ids.items(), key=lambda pair: (pair[0] == "(default)") != check_owner):
        published[name] = snapshot(new, None if name == "(default)" else new_id)["seq"]
    report["published"] = published
    print(f"5. the new home connected to {cloud_name(args, relay)} and published a "
          f"first snapshot of every database under its new id: {published}", flush=True)
    if check_owner:
        def catalog(*args):
            return new.run(["--data-dir", str(new.node.home), "cloud", "databases", "--json", *args],
                           env={"LASTDB_RELAY_URL": url})["databases"]

        require({r["database_id"] for r in catalog()} == set(new_ids.values()), "owner directory mismatch")
        selected = new_ids[EXTRA]
        command = [str(new.cli), "--data-dir", str(new.node.home), "cloud", "databases"]
        env = {**new.cli_env(), "LASTDB_RELAY_URL": url}
    if not relay.deployed:
        left = [n for n, i in old_ids.items() if (relay.data / "logs" / i).exists()]
        require(not left, f"the relay holds something under an old id: {left}")
    try:
        if check_owner:
            mismatch = subprocess.run([*command, "--delete", selected, "--confirm", new_ids["(default)"]],
                                      env=env, capture_output=True, timeout=30, check=False)
            require(mismatch.returncode != 0 and all(not r["delete_after_ms"] for r in catalog()),
                    "mismatched deletion confirmation changed the account")
            start_ms = time.time_ns() // 1_000_000
            due = catalog("--delete", selected, "--confirm", selected)[0]["delete_after_ms"]
            day = 86_400_000
            require(start_ms - 120_000 <= due - 30 * day <= time.time_ns() // 1_000_000 + 120_000,
                    "owner deadline is not 30 days from the request")
            require(catalog("--delete", selected, "--confirm", selected)[0]["delete_after_ms"] == due,
                    "retry changed deletion deadline")
            pending = {r["database_id"]: r["delete_after_ms"] for r in catalog()}
            require(pending == {i: (due if i == selected else 0) for i in new_ids.values()},
                    "scheduling one cloud deletion affected another database")
            visible = subprocess.run(command, env=env, capture_output=True, text=True, timeout=30, check=True)
            require(any(selected in line and "deletion scheduled" in line for line in visible.stdout.splitlines()),
                    "the CLI hid a scheduled deletion")
            require(catalog("--cancel-delete", selected)[0]["delete_after_ms"] == 0, "cancellation failed")
            require(all(not row["delete_after_ms"] for row in catalog()), "pending deletion survived cancellation")
            # Keep one request open through phrase recovery. The owner can
            # still undo it after recovering to a different home.
            catalog("--delete", selected, "--confirm", selected)
        # Phone keyboards can capitalize the first word or insert extra spaces.
        entered = "  ".join(phrase.split()).capitalize()
        recovered = restored.restore(entered)
        require({r["database"] for r in recovered["databases"]} == set(new_ids.values()),
                "phrase-only restore did not discover all owned databases")
        report["restore_explicit_ids"] = 0
        if check_owner:
            canceled = restored.run(["--data-dir", str(restored.node.home), "cloud", "databases", "--json",
                                     "--cancel-delete", selected], env={"LASTDB_RELAY_URL": url})
            require(canceled["databases"][0]["delete_after_ms"] == 0, "recovered owner could not cancel")
            require(all(not r["delete_after_ms"] for r in catalog()), "cancel not visible to the original owner")
            report["owner_recovery"] = {"window_days": 30, "personal_first": True,
                                        "only_selected_pending": True, "recovered_owner_canceled": True}
            print("Verified 30-day owner deadline, sibling isolation and cancellation after phrase restore", flush=True)
    finally:
        if check_owner and "owner_recovery" not in report:
            # A lost response can follow a successful schedule. Cancel even then.
            catalog("--cancel-delete", selected)
    restored.start()
    held = databases(restored.node)
    require(new_ids == held, f"the restored home holds {held}, not every new id {new_ids}")
    again_counts = equal_homes(new.node, restored.node, new_ids, new_ids, work, "restore of the new backup")
    require(again_counts == expected, f"unexpected counts after restore: {again_counts}")
    report["restored"] = again_counts
    print(f"6. a fresh home restored the new backup from the recovery phrase alone and equals the new home: {again_counts}",
          flush=True)
    if old_online:
        from_old = Device("restored-old", old_args, out, relay, node_class=PreviousBuildNode)
        devices.append(from_old)
        from_old.restore(phrase, id_field="database_id")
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
    parser.add_argument("--version-marker", help="verified signed package version (default: CI build marker)")
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--relay-bin", help="run a reference_relay of this binary")
    where.add_argument("--relay-url", help="LastDB Cloud DEV (or PROD with --cloud prod), through its routes only")
    parser.add_argument("--cloud", choices=("dev", "prod"), default="dev",
                        help="which LastDB Cloud --relay-url is; prod: the old home never connects, the run erases itself")
    parser.add_argument("--verify-dev-account", action="store_true")
    parser.add_argument("--after-connect", help="with --cloud prod: a command run with the account id once the new home connects")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("this proof runs only on an isolated CI runner")
    if args.verify_dev_account:
        require(args.cloud == "dev" and args.relay_url, "DEV account check needs the DEV relay")
        require_dev_account_scope(args.relay_url)
    if args.cloud == "prod" and not args.relay_url:
        raise SystemExit("--cloud prod needs --relay-url")
    args.output.mkdir(parents=True, exist_ok=True)
    relay = DeployedRelay(args.relay_url) if args.relay_url else Relay(Path(args.relay_bin), args.output)
    if not relay.deployed:
        relay.start()
    work = Path(tempfile.mkdtemp(prefix="home-move-"))
    run = {}
    erase = relay.deployed and args.cloud == "prod"
    try:
        report, _ = prove(args, relay, args.output, work, run)
        if erase:
            report["erased"] = home_move_prod.erase_run(relay, run)
            erase = False
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
        line = f"Home move proof passed ({report['source']} to the build under test, against {cloud_name(args, relay)})"
        print(line, flush=True)
        append_step_summary(f"## {line}\n```json\n{json.dumps(report, indent=1)}\n```\n")
        if relay.deployed and args.cloud == "dev":
            from pause_resume_relay import sweep
            sweep(run["devices"][1])
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        print(f"FAILED: {error}", file=sys.stderr)
        for device in run.get("devices", []):
            print(f"{device.name}:", file=sys.stderr)
            print("\n".join(device.warnings()), file=sys.stderr)
        if erase:  # the run failed: erase what it may have left on PROD anyway
            try:
                home_move_prod.erase_run(relay, run)
            except Exception as cleanup:  # noqa: BLE001 reported; the run has failed already
                print(f"::error::the erase of the run's databases from LastDB Cloud PROD failed: {cleanup}", file=sys.stderr)
        raise SystemExit(1) from error
    finally:
        devices = run.get("devices", [])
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
