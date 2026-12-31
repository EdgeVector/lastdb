#!/usr/bin/env python3
"""The one-time home copy across a home format change, rehearsed on two real nodes with synthetic data.

The source is the owner's build, the pinned nightly of `pinned_home_proof.py` (`nightly-20261211-f42f42d8d`,
home format 16, API 55). The target is the build under test. Both run at once on separate homes. `lastdb home` of the build under test (the
user command, `scripts/home/copy.py` inside the signed CLI) reads the source and writes the target
through the normal calls. The data has the size of the owner's home:
108 schemas, about 20,000 records, the largest schema 6,200 records with long text, some files.
Then `verify` compares the nodes, a second `copy` writes nothing, and the target restarts and reads equal.
When that nightly speaks an API below this contract, those old-client writes are skipped: the strict
contract breaks the older declare-schema body on purpose. The same-version member proof still runs.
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
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release"), str(_OPS.parent / "lib")]
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import require  # noqa: E402
import upgrade_proof  # noqa: E402
import home_copy_members_proof  # noqa: E402
import home_copy_strict  # noqa: E402
import lastdb_contract  # noqa: E402
from previous_build import PreviousBuildNode, database_route  # noqa: E402
import v1_records as v1  # noqa: E402

from pinned_home_proof import PIN  # noqa: E402

# The source build: the pinned format-16 nightly, the build the owner's home runs.
TAG = PIN["tag"]
SOURCE_API = 55
SMALL, PER_SMALL, BIG = 106, 130, 6200
WORDS = "alpha record note design decision papercut sync relay snapshot key schema owner device cloud".split()


def declare(node, app, name, fields, marks=None, hash_range=False, database=None):
    primary = {"kind": "hash_range", "range_type": "string"} if hash_range else {"kind": "hash"}
    schema = v1.contract.declared_schema(
        name, {"primary": primary},
        dict.fromkeys(fields, "string"), {f: f"home copy {f}" for f in fields}, marks)
    node.call(*database_route(node, "POST", "/api/apps/declare-schema", database,
                              {"app_id": app, "schema": home_copy_strict.old_declare_form(node, schema)}))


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
    path, _ = database_route(node, "GET", "/api/schemas?include_full=true&include_definitions=true"
                             "&include_definition_ids=true", database)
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
    return lastdb_contract.validate("HomeCopyReportJson", json.loads(report.read_text()))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    work = Path(tempfile.mkdtemp(prefix="home-copy-"))
    previous = upgrade_proof.fetch_release(work, TAG)
    require(previous["version"] == PIN["version"] and previous["source_git_oid"] == PIN["source"],
            f"{TAG} is {previous['version']} at {previous['source_git_oid']}, not the pin")
    print(f"source build {previous['version']} at {previous['source_git_oid']}", flush=True)
    for name in ("source", "target"):
        (args.output / name).mkdir(parents=True)
    source = PreviousBuildNode(previous["daemon"], previous["version"], args.output / "source")
    source.version_marker = previous["version"]
    target = Node(Path(args.daemon), args.revision, args.output / "target")
    files = work / "files"
    files.mkdir(mode=0o700)
    media = work / "media"
    media.mkdir(mode=0o700)
    try:
        source.start()
        require(source.api_version == SOURCE_API, f"the source is API {source.api_version}, not the owner's {SOURCE_API}")
        line = home_copy_strict.seed_and_copy(source, target, args, previous, media, files, work)
    finally:
        try:
            target.close()
        finally:
            source.close()
    members = home_copy_members_proof.prove(args)
    append_step_summary("## One-time home copy from the pinned format-16 build on two real nodes\n" + line + "\n" + members + "\n")


if __name__ == "__main__":
    main()
