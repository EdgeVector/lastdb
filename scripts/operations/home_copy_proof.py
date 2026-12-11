#!/usr/bin/env python3
"""The home copy of step 8.6, rehearsed on two real nodes with synthetic data.

The source is the owner's build, the published nightly `nightly-20261201-b2d0bf971` (home format 15,
API 50). The target is the build under test. Both run at once on separate homes. `lastdb home` of the build under test (the
user command, `scripts/home/copy.py` inside the signed CLI) reads the source and writes the target
through the normal calls. The data has the size of the owner's home:
108 schemas, about 20,000 records, the largest schema 6,200 records with long text, some files.
Then `verify` compares the nodes, a second `copy` writes nothing, and the target restarts and reads equal.
"""
import argparse
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release")]
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import Device, Relay, wait  # noqa: E402
from existing_home_proof import snapshots_on  # noqa: E402
import argparse as _argparse  # noqa: E402
import shutil
import time
from record_runs import require  # noqa: E402
import upgrade_proof  # noqa: E402
import home_copy_members_proof  # noqa: E402
import v1_records as v1  # noqa: E402
from stable_place import expand_manifest_schema  # noqa: E402

# The pinned source build (TAG below) reads the cloud API URL only under its older key name.
# The build under test reads `cloud_api` and ignores the older key.
SYNTHETIC_DEV_ENDPOINTS = {"cloud_api": "https://dev-proof.invalid", "exemem_api": "https://dev-proof.invalid"}

TAG = "nightly-20261201-b2d0bf971"
SMALL, PER_SMALL, BIG = 106, 130, 6200
WORDS = "alpha record note design decision papercut sync relay snapshot key schema owner device cloud".split()


def declare(node, app, name, fields, marks=None, hash_range=False, database=None):
    body = {"name": name, "schema_type": "HashRange" if hash_range else "Hash",
            "record_keys": {"primary": {"kind": "hash_range", "range_type": "String"} if hash_range else {"kind": "hash"},
                            "alternates": {}},
            "fields": {f: {"type": "String", "description": f"home copy {f}"} | (marks or {}).get(f, {}) for f in fields}}
    path = "/api/apps/declare-schema" if database is None else f"/api/databases/{database}/apps/declare-schema"
    node.call(path, {"app_id": app, "schema": expand_manifest_schema(body)})


def text(rng, size):
    out, n = [], 0
    while n < size:
        word = rng.choice(WORDS)
        out.append(word)
        n += len(word) + 1
    return " ".join(out)


def seed(node, files, small=SMALL, per_small=PER_SMALL, big=BIG, nfiles=20):
    rng = random.Random(8)
    marks = {"tag": {"alternate_key": True}}
    total = 0
    for s in range(small):
        app = f"copy{s:03d}"
        declare(node, app, "Item", ["id", "title", "tag"], marks, hash_range=(s % 5 == 0))
        items = []
        for n in range(per_small):
            key = {"hash": f"k{n:04d}"} | ({"range": f"r{n % 7}"} if s % 5 == 0 else {})
            items.append(v1.create_item(f"{app}/Item", key, {"id": f"k{n}", "title": text(rng, 40), "tag": f"t{n % 9}"}))
        for i in range(0, len(items), 100):
            v1.write_items(node, items[i:i + 100])
        total += len(items)
    declare(node, "copybig", "Note", ["id", "body", "tag"], marks)
    for i in range(0, big, 50):
        v1.write_items(node, [v1.create_item("copybig/Note", {"hash": f"n{n:05d}"},
                                             {"id": f"n{n}", "body": text(rng, rng.randint(2_000, 20_000)), "tag": f"t{n % 20}"})
                              for n in range(i, min(i + 50, big))])
    declare(node, "copyfile", "Doc", ["id", "tag"])
    for n in range(nfiles):
        path = files / f"source-{n}.bin"
        path.write_bytes(os.urandom(50_000 + n))
        v1.write_items(node, [v1.create_item("copyfile/Doc", {"hash": f"d{n}"}, {"id": f"d{n}", "tag": "f"},
                                             file={"path": str(path), "name": f"doc{n}.bin",
                                                   "media_type": "application/octet-stream"})])
    return total + big + nfiles


EXTRA = "extra-owned"
EXTRA_COUNTS = {"copyextra/Item": 300, "copyextra/Ranged": 40, "copyextra/Doc": 3}


def seed_extra(node, media):
    """A second owned database with three schemas (hash, hash+range, files), apart from the default one."""
    db = node.call("/api/databases", {"name": EXTRA})[0]["database"]["id"]
    marks = {"tag": {"alternate_key": True}}
    declare(node, "copyextra", "Item", ["id", "title", "tag"], marks, database=db)
    declare(node, "copyextra", "Ranged", ["id", "title", "tag"], marks, hash_range=True, database=db)
    declare(node, "copyextra", "Doc", ["id", "tag"], database=db)
    n_item, n_ranged, n_doc = (EXTRA_COUNTS[k] for k in ("copyextra/Item", "copyextra/Ranged", "copyextra/Doc"))
    for i in range(0, n_item, 100):
        v1.write_items(node, [v1.create_item("copyextra/Item", {"hash": f"e{n:04d}"},
                                             {"id": f"e{n}", "title": f"extra title {n}", "tag": f"t{n % 5}"}, database=db)
                              for n in range(i, min(i + 100, n_item))])
    v1.write_items(node, [v1.create_item("copyextra/Ranged", {"hash": f"h{n:03d}", "range": f"r{n % 4}"},
                                         {"id": f"h{n}", "title": f"ranged {n}", "tag": "x"}, database=db)
                          for n in range(n_ranged)])
    for n in range(n_doc):
        path = media / f"extra-{n}.bin"
        path.write_bytes(os.urandom(2_000 + n))
        v1.write_items(node, [v1.create_item("copyextra/Doc", {"hash": f"x{n}"}, {"id": f"x{n}", "tag": "f"}, database=db,
                                             file={"path": str(path), "name": f"extra{n}.bin",
                                                   "media_type": "application/octet-stream"})])
    return sum(EXTRA_COUNTS.values())


def database_by_name(node, name):
    rows = [d for d in node.call("/api/databases")[0]["databases"] if d.get("name") == name]
    require(len(rows) == 1 and not rows[0].get("default") and not rows[0].get("publisher"),
            f"{node} does not hold exactly one owned non-default database named {name}: {rows!r}")
    return rows[0]["id"]


def schemas_in(node, database):
    path = f"/api/databases/{database}/schemas?include_full=true&include_definitions=true&include_definition_ids=true"
    return {r["name"]: r.get("field_keys") for r in node.call(path)[0]["schemas"] if r["name"].startswith("copyextra/")}


def check_extra(source, target):
    """The target holds the same owned database: same schemas, same record counts, same sample values, and nothing leaked."""
    sdb, tdb = database_by_name(source, EXTRA), database_by_name(target, EXTRA)
    a, b = schemas_in(source, sdb), schemas_in(target, tdb)
    require(set(a) == set(EXTRA_COUNTS) and a == b, f"the target database has other schemas: {a!r} vs {b!r}")
    default_names = {r["name"] for r in target.call("/api/schemas")[0]["schemas"]}
    require(not default_names & set(EXTRA_COUNTS), "the extra database's schemas leaked into the default database of the target")
    seen = {}
    for schema, expected in EXTRA_COUNTS.items():
        keys = v1.read_items(target, [v1.key_list(schema, limit=1000, database=tdb)])[0]["keys"]
        source_keys = v1.read_items(source, [v1.key_list(schema, limit=1000, database=sdb)])[0]["keys"]
        require(len(keys) == expected == len(source_keys), f"{schema}: target {len(keys)}, source {len(source_keys)}, expected {expected}")
        sample = [{"hash": k["hash"], **({"range": k["range"]} if k.get("range") else {})} for k in keys[:: max(1, expected // 8)]]
        rows_a = v1.read_items(source, [v1.point(schema, k, database=sdb) for k in sample])
        rows_b = v1.read_items(target, [v1.point(schema, k, database=tdb) for k in sample])
        for k, ra, rb in zip(sample, rows_a, rows_b):
            require(len(ra["records"]) == len(rb["records"]) == 1 and ra["records"][0]["record"] == rb["records"][0]["record"],
                    f"{schema} {k}: the sample record differs")
            require(bool(ra["records"][0].get("file")) == bool(rb["records"][0].get("file")), f"{schema} {k}: the file differs")
        seen[schema] = f"{len(keys)} keys, {len(sample)} samples equal"
    return seen


def copy(cli, source, target, mode, files, report):
    command = [cli, "home", mode, "--source-socket", str(source.socket),
               "--target-socket", str(target.socket), "--files-dir", str(files), "--report", str(report)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(done.stdout, done.stderr, flush=True)
    require(done.returncode == 0, f"home_copy {mode} exited {done.returncode}")
    return json.loads(report.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    work = Path(tempfile.mkdtemp(prefix="home-copy-"))
    previous = upgrade_proof.fetch_release(work, TAG)
    print(f"source build {previous['version']} at {previous['source_git_oid']}", flush=True)
    for name in ("source", "target"):
        (args.output / name).mkdir(parents=True)
    source = Node(previous["daemon"], previous["version"], args.output / "source")
    source.version_marker = previous["version"]
    target = Node(Path(args.daemon), args.revision, args.output / "target")
    files = work / "files"
    files.mkdir(mode=0o700)
    media = work / "media"
    media.mkdir(mode=0o700)
    try:
        source.start()
        require(source.api_version == 50, f"the source is API {source.api_version}, not the owner's 50")
        records = seed(source, media)
        extra = seed_extra(source, media)
        records += extra
        print(f"1. the source ({previous['version']}, API {source.api_version}) holds {records} records", flush=True)
        target.start()
        first = copy(args.cli, source, target, "copy", files, work / "copy.json")
        require(first["records_copied"] == records, f"copied {first['records_copied']} of {records}")
        check = copy(args.cli, source, target, "verify", files, work / "verify.json")
        extra_seen = check_extra(source, target)
        print(f"1b. the second owned database {EXTRA!r} on the target equals the source: {json.dumps(extra_seen)}", flush=True)
        again = copy(args.cli, source, target, "copy", files, work / "again.json")
        require(again["records_copied"] == 0, "a second copy wrote records")
        target.stop()
        target.start()
        copy(args.cli, source, target, "verify", files, work / "verify2.json")
        check_extra(source, target)
    finally:
        try:
            target.close()
        finally:
            source.close()
    line = (f"Home copy from {previous['version']} (API {first['source_api']}) to the build under test "
            f"(API {first['target_api']}): {records} records in {len(first['schemas'])} schemas, copied in "
            f"{first['seconds']} s ({first.get('records_per_second')} records/s), including the owned database {EXTRA!r} "
            f"({extra} records, schemas and sample values equal). Verify equal, second copy wrote "
            f"nothing, equal after a restart ({check['seconds']} s to verify).\n")
    print(line, flush=True)
    cloud = cloud_first_start(args, previous, work)
    members = home_copy_members_proof.prove(args)
    append_step_summary("## Home copy of step 8.6 on two real nodes\n" + line + cloud + "\n" + members + "\n")


PLACEHOLDER_KEY = "em_" + "ab" * 24


def relay_streams(relay, database):
    """Every stream the relay holds of one database: `author/device` -> its entries."""
    found = {}
    for directory in sorted((relay.data / "logs" / database).glob("*/*")):
        if directory.is_dir():
            found[f"{directory.parent.name[:8]}/{directory.name[:8]}"] = len(relay.stream_entries(
                database, directory.name))
    return found


def wait_for_device_trim(relay, database, device_id, seconds=90):
    """Wait until the old device stream's post-snapshot trim stops changing.

    `backup snapshot --wait` returns once the snapshot entry is on the relay. A later sync
    turn of the still-running node calls `log/trim` and drops the entries that snapshot
    covers. The floor moves, then the stored count falls (to zero when nothing was written
    after the snapshot). Two matching reads after the floor has moved means that call has
    finished. Returns `(settled, floor, stored entries)`. A slow trim does not fail the proof:
    the sample is whatever the relay holds when the wait ends.
    """
    deadline = time.monotonic() + seconds
    previous = None
    floor, count = 0, None
    while time.monotonic() < deadline:
        floor = relay.stream_floor(database, device_id)
        count = len(relay.stream_entries(database, device_id))
        current = (floor, count)
        if floor > 0 and snapshots_on(relay, database) == 1 and previous == current:
            return True, floor, count
        previous = current
        time.sleep(0.5)
    return False, floor, count


def relay_unchanged_or_trimmed(before, after, snapshots, device_id):
    """The snapshot is still on the relay, and stream counts are equal or only the old device log shrank.

    Publisher trim removes covered entries and leaves the stream directory, the snapshot entry,
    and every other stream's count. A missing snapshot, an extra snapshot, a stream that
    appeared or disappeared, a higher count, or a change to any stream but the old device is
    not this.
    """
    if snapshots != 1 or set(before) != set(after):
        return False
    matched = [key for key in before if key.endswith("/" + device_id[:8])]
    if len(matched) != 1:
        return before == after
    old_key = matched[0]
    if after[old_key] > before[old_key]:
        return False
    return all(after[key] == before[key] for key in before if key != old_key)


def cloud_first_start(args, previous, work):
    """The owner's build backs up to a relay; the same identity continues on a new home of the build under test."""
    relay = Relay(Path(args.relay_bin), args.output)
    relay.start()
    old_args = _argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]),
                                   revision=previous["source_git_oid"])
    old = Device("old-owner", old_args, args.output, relay)
    old.node.version_marker = previous["version"]
    new = Device("new-owner", args, args.output, relay)
    third = Device("third-from-phrase", args, args.output, relay)
    synthetic_dev_env = {"LASTDB_DEV_ENVIRONMENTS_JSON": json.dumps(SYNTHETIC_DEV_ENDPOINTS)}
    for device in (old, new, third):
        device.node.environment.update(synthetic_dev_env)
    try:
        phrase = old.init()
        old.run(["--data-dir", str(old.node.home), "backup", "connect", "--existing", "--env", "dev",
                 "--api-key-stdin", "--json"], text=PLACEHOLDER_KEY, env=synthetic_dev_env)
        old.start()
        media = work / "cloud-media"
        media.mkdir(mode=0o700)
        records = seed(old.node, media, small=20, per_small=50, big=300, nfiles=3)
        wait("the old build to upload every write", old.synced_up, seconds=600)
        old.snapshot_now()
        require(snapshots_on(relay, old.database) == 1, "the old build's snapshot is not on the relay")
        # Trim is a later sync turn. Sample once it settles so a refused copy is not judged
        # against the pre-trim entry count.
        settled, floor, held = wait_for_device_trim(relay, old.database, old.device_id())
        before = relay_streams(relay, old.database)
        print(f"C1. the old build ({previous['version']}) holds {records} records, backed up to the relay under "
              f"its own sealing: streams {before}, snapshots {snapshots_on(relay, old.database)}, "
              f"old device log floor {floor} holding {held} entries, trim settled: {settled}", flush=True)
        # The same identity on a new home. No relay while the records are copied.
        new.node.home.mkdir(mode=0o700)
        shutil.copy2(old.node.home / "identity.key", new.node.home / "identity.key")
        new.node.environment.pop("LASTDB_RELAY_URL")
        new.start()
        require(new.database == old.database, "the new home has another default database id")
        files = work / "cloud-files"
        copied = copy(args.cli, old.node, new.node, "copy", files, work / "cloud-copy.json")
        copy(args.cli, old.node, new.node, "verify", files, work / "cloud-verify.json")
        new.stop()
        print(f"C2. copied {copied['records_copied']} records to a new home with the same identity, "
              f"database {new.database[:12]}, no relay", flush=True)
        new.run(["--data-dir", str(new.node.home), "backup", "connect", "--existing", "--env", "dev",
                 "--api-key-stdin", "--json"], text=PLACEHOLDER_KEY, env=synthetic_dev_env)
        started = time.monotonic()
        new.point_at(relay.url)
        print(f"C3. the new build started on the new home with the relay and the same account "
              f"({time.monotonic() - started:.1f} s to serve)", flush=True)
        seen = {}
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            sync = new.sync_status()
            mark = new.log_dir() / "restore-pending"
            seen = {"seconds": round(time.monotonic() - started, 1), "mark": mark.read_text()[:300] if mark.exists() else None,
                    "spool": new.spool_state(), "snapshot_last": (new.log_dir() / "snapshot-last.json").exists(),
                    "error": sync.get("last_error") if isinstance(sync, dict) else sync}
            if seen["snapshot_last"] and new.synced_up():
                break
            if "cannot publish an initial snapshot" in str(seen["error"]) and time.monotonic() - started > 30:
                break
            time.sleep(1)
        print(f"C4. observed on the new home: {json.dumps(seen, default=str)}", flush=True)
        for line in new.warnings(all_lines=True)[:40]:
            print("    node.log: " + line[:300], flush=True)
        after = relay_streams(relay, new.database)
        print(f"C5. the relay now holds streams {after}, snapshots {snapshots_on(relay, new.database)}; "
              f"before it held {before}; old device {old.device_id()[:8]}, new device {new.device_id()[:8]}", flush=True)
        for line in new.entries():
            print("    " + line[:600], flush=True)
        published = bool(seen.get("snapshot_last")) and new.synced_up()
        refused = "cannot publish an initial snapshot: the relay already holds device streams" in str(seen["error"])
        snaps = snapshots_on(relay, new.database)
        require(published or refused, f"the new home neither published nor was refused as expected: {seen!r}")
        # A refused home publishes nothing. The still-running old node may still trim the log
        # its snapshot covers. That keeps the snapshot and does not touch the other streams.
        kept = relay_unchanged_or_trimmed(before, after, snaps, old.device_id())
        require(published or kept, f"the old streams on the relay changed: {before} -> {after}, snapshots {snaps}")
        copy(args.cli, old.node, new.node, "verify", work / "cloud-files", work / "cloud-verify2.json")
        erased = "not needed"
        if refused:
            # The supported path: the old home is stopped, and the new home erases the old relay
            # copy (`database.reset`, relay protocol 9) and publishes its own first snapshot.
            old.stop()
            report = new.run(["backup", "snapshot", "--wait", "--erase-old-backup"],
                             env={"LASTDB_SOCKET_PATH": str(new.node.socket), "LASTDB_HOME": str(new.node.home)})
            # The copy wrote nothing new, so the spool is empty: the proof is the first snapshot
            # this home published and what the relay holds now.
            wait("the new home's first snapshot after the erase",
                 lambda: (new.log_dir() / "snapshot-last.json").exists(), seconds=120)
            replaced = relay_streams(relay, new.database)
            print(f"C5b. after --erase-old-backup: report {report!r}; relay streams {replaced}; snapshots "
                  f"{snapshots_on(relay, new.database)}; sync {json.dumps(new.sync_status(), default=str)[:600]}",
                  flush=True)
            old_prefix = f"{old.device_id()[:8]}"
            require(not any(key.endswith("/" + old_prefix) for key in replaced),
                    f"the old device stream is still on the relay after the erase: {replaced}")
            require(snapshots_on(relay, new.database) == 1, "the new home's first snapshot is not on the relay")
            published = (new.log_dir() / "snapshot-last.json").exists()
            sync = new.sync_status() or {}
            catch_up = (sync.get("databases") or {}).get(new.database, {}).get("catch_up")
            require(catch_up is None and not (new.log_dir() / "restore-pending").exists(),
                    f"the erase left a catch-up mark on the copied home: {catch_up!r}")
            erased = f"erased; relay now holds {replaced}; snapshot seq {report.get('snapshot_seq')}"
        require(published, "the new home did not publish its first snapshot")
        try:
            third.restore(phrase)
            restored = "restored"
        except RuntimeError as error:
            restored = f"refused: {str(error)[-400:]}"
        print(f"C6. new home publishes: {published}; refused as an initial snapshot over existing device streams: "
              f"{refused}; its local records still equal the old node's; a restore from the phrase alone: {restored}",
              flush=True)
        require(restored == "restored", f"a restore from the phrase alone failed: {restored}")
        if published:
            third.start()
            copy(args.cli, new.node, third.node, "verify", work / "third-files", work / "third-verify.json")
        return (f"Cloud first start: old streams {before}; after {seen['seconds']} s on the new home {after}; "
                f"published: {published}; refused with existing streams: {refused}; old copy: {erased}; "
                f"old device log trim settled before the copy: {settled}; restore from the phrase: {restored}.")
    finally:
        cleanup_owned((third, new, old), (relay,))


if __name__ == "__main__":
    main()
