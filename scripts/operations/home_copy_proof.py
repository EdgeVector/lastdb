#!/usr/bin/env python3
"""The home copy of step 8.6, rehearsed on two real nodes with synthetic data.

The source is the owner's build, the published nightly `nightly-20261201-b2d0bf971` (home format 15,
API 50). The target is the build under test. Both run at once on separate homes. `home_copy.py` reads
the source and writes the target through the normal calls. The data has the size of the owner's home:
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
from record_runs import require  # noqa: E402
import upgrade_proof  # noqa: E402
import v1_records as v1  # noqa: E402
from stable_place import expand_manifest_schema  # noqa: E402

TAG = "nightly-20261201-b2d0bf971"
SMALL, PER_SMALL, BIG = 106, 130, 6200
WORDS = "alpha record note design decision papercut sync relay snapshot key schema owner device cloud".split()


def declare(node, app, name, fields, marks=None, hash_range=False):
    body = {"name": name, "schema_type": "HashRange" if hash_range else "Hash",
            "record_keys": {"primary": {"kind": "hash_range", "range_type": "String"} if hash_range else {"kind": "hash"},
                            "alternates": {}},
            "fields": {f: {"type": "String", "description": f"home copy {f}"} | (marks or {}).get(f, {}) for f in fields}}
    node.call("/api/apps/declare-schema", {"app_id": app, "schema": expand_manifest_schema(body)})


def text(rng, size):
    out, n = [], 0
    while n < size:
        word = rng.choice(WORDS)
        out.append(word)
        n += len(word) + 1
    return " ".join(out)


def seed(node, files):
    rng = random.Random(8)
    marks = {"tag": {"alternate_key": True}}
    total = 0
    for s in range(SMALL):
        app = f"copy{s:03d}"
        declare(node, app, "Item", ["id", "title", "tag"], marks, hash_range=(s % 5 == 0))
        items = []
        for n in range(PER_SMALL):
            key = {"hash": f"k{n:04d}"} | ({"range": f"r{n % 7}"} if s % 5 == 0 else {})
            items.append(v1.create_item(f"{app}/Item", key, {"id": f"k{n}", "title": text(rng, 40), "tag": f"t{n % 9}"}))
        for i in range(0, len(items), 100):
            v1.write_items(node, items[i:i + 100])
        total += len(items)
    declare(node, "copybig", "Note", ["id", "body", "tag"], marks)
    for i in range(0, BIG, 50):
        v1.write_items(node, [v1.create_item("copybig/Note", {"hash": f"n{n:05d}"},
                                             {"id": f"n{n}", "body": text(rng, rng.randint(2_000, 20_000)), "tag": f"t{n % 20}"})
                              for n in range(i, min(i + 50, BIG))])
    declare(node, "copyfile", "Doc", ["id", "tag"])
    for n in range(20):
        path = files / f"source-{n}.bin"
        path.write_bytes(os.urandom(50_000 + n))
        v1.write_items(node, [v1.create_item("copyfile/Doc", {"hash": f"d{n}"}, {"id": f"d{n}", "tag": "f"},
                                             file={"path": str(path), "name": f"doc{n}.bin",
                                                   "media_type": "application/octet-stream"})])
    return total + BIG + 20


def copy(source, target, mode, files, report):
    command = [sys.executable, str(_OPS / "home_copy.py"), mode, "--source-socket", str(source.socket),
               "--target-socket", str(target.socket), "--files-dir", str(files), "--report", str(report)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(done.stdout, done.stderr, flush=True)
    require(done.returncode == 0, f"home_copy {mode} exited {done.returncode}")
    return json.loads(report.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    work = Path(tempfile.mkdtemp(prefix="home-copy-"))
    previous = upgrade_proof.fetch_release(work, TAG)
    print(f"source build {previous['version']} at {previous['source_git_oid']}", flush=True)
    for name in ("source", "target"):
        (args.output / name).mkdir(parents=True)
    env = {"EXEMEM_API_URL": "http://127.0.0.1:9"}
    source = Node(previous["daemon"], previous["version"], args.output / "source", environment=env)
    source.version_marker = previous["version"]
    target = Node(Path(args.daemon), args.revision, args.output / "target", environment=env)
    files = work / "files"
    files.mkdir(mode=0o700)
    media = work / "media"
    media.mkdir(mode=0o700)
    try:
        source.start()
        require(source.api_version == 50, f"the source is API {source.api_version}, not the owner's 50")
        records = seed(source, media)
        print(f"1. the source ({previous['version']}, API {source.api_version}) holds {records} records", flush=True)
        target.start()
        first = copy(source, target, "copy", files, work / "copy.json")
        require(first["records_copied"] == records, f"copied {first['records_copied']} of {records}")
        check = copy(source, target, "verify", files, work / "verify.json")
        again = copy(source, target, "copy", files, work / "again.json")
        require(again["records_copied"] == 0, "a second copy wrote records")
        target.stop()
        target.start()
        copy(source, target, "verify", files, work / "verify2.json")
    finally:
        try:
            target.close()
        finally:
            source.close()
    line = (f"Home copy from {previous['version']} (API {first['source_api']}) to the build under test "
            f"(API {first['target_api']}): {records} records in {len(first['schemas'])} schemas, copied in "
            f"{first['seconds']} s ({first.get('records_per_second')} records/s). Verify equal, second copy wrote "
            f"nothing, equal after a restart ({check['seconds']} s to verify).\n")
    print(line, flush=True)
    append_step_summary("## Home copy of step 8.6 on two real nodes\n" + line)


if __name__ == "__main__":
    main()
