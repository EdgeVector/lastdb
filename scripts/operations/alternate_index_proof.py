#!/usr/bin/env python3
"""A home damaged by a build without the alternate-key index is checked and rebuilt by the build under test.

The nightly `nightly-20261130-ddcd09f14` (commit ddcd09f14, with #2043) wrote no `ak:` row. A home
that ran it has three kinds of damage: a record created then has no row, a record whose alternate
address changed then keeps its old row, and a record deleted then keeps its row. This proof makes
that damage the way it was made, with real builds on one home:

1. The build under test makes the home and writes 302 records of a schema with one alternate key.
   `lastdb admin alternate-keys check` is clean.
2. That nightly opens the same home, creates 150 records, changes the alternate address of one
   record and deletes one record. Its binaries are downloaded from the release and checked
   against `SHA256SUMS.txt` and the manifest, as `upgrade_proof.py` does.
3. The build under test opens the home again. `check` exits 1 and reports 151 missing rows, 1 row
   without a record and 1 row not matching. A read through the key over a stale row is refused,
   and the records without rows are not returned.
4. `lastdb admin alternate-keys rebuild` deletes the 2 stale rows and writes the 151 missing ones.
   A second rebuild changes nothing. `check` exits 0 for the schema and for every schema.
5. Each read through the key returns exactly its records, in order, 64 to a page, and a delete
   after the rebuild removes its row.

Real processes only. The nightly ships Apple silicon only, so this runs on the macOS runner of the
upgrade proof. The tag is fixed: a later nightly writes the rows and makes no damage.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import FIELDS, RANGED, definition, require, system_seed  # noqa: E402
from upgrade_proof import fetch_release  # noqa: E402
import v1_records as v1  # noqa: E402

TAG = "nightly-20261130-ddcd09f14"
SCHEMA = "AlternateIndexProof"
STAY = [f"stay-{n:04d}" for n in range(300)]
BORN = [f"born-{n:04d}" for n in range(150)]
COUNTS = ("records", "rows", "missing_rows", "rows_without_record", "rows_not_matching",
          "rows_deleted", "rows_written")
WHOLE = dict.fromkeys(COUNTS, 0) | {"records": 302, "rows": 302}
DAMAGED = dict.fromkeys(COUNTS, 0) | {"records": 451, "rows": 302, "missing_rows": 151,
                                      "rows_without_record": 1, "rows_not_matching": 1}
CLEAN = dict.fromkeys(COUNTS, 0) | {"records": 451, "rows": 451}


def item(key, bucket):
    return v1.create_item(SCHEMA, {"hash": key}, {"id": key, "bucket": bucket, "value": "v"},
                          alternates={"by_bucket": {"hash": bucket, "range": key}})


def through(node, bucket):
    """Every key under one bucket through the alternate key, 64 to a page, or the refusal."""
    found, cursor = [], None
    while True:
        read = v1.range_read(SCHEMA, {"hash": bucket}, via="by_bucket", limit=64, cursor=cursor)
        page = v1.read_items(node, [read], strict=False)[0]
        if "error" in page:
            return page["error"]["message"]
        found.extend(row["key"]["hash"] for row in page["records"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return found


def admin(node, cli, action, schema=SCHEMA):
    """`lastdb admin alternate-keys <action>`: the exit code and the report of each schema, by name."""
    arguments = ["admin", "alternate-keys", action, "--json"] + (["--schema", schema] if schema else [])
    environment = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB")}
    environment.update(LASTDB_HOME=str(node.home), LASTDB_SOCKET_PATH=str(node.socket))
    result = subprocess.run([str(cli), *arguments], capture_output=True, text=True, timeout=600,
                            check=False, env=environment)
    try:
        reports = {row["schema"]: row for row in json.loads(result.stdout)["schemas"]}
    except (ValueError, KeyError, TypeError) as error:
        raise RuntimeError(f"alternate-keys {action} printed no report: {result.stdout!r} {result.stderr!r}") from error
    return result.returncode, reports


def one(node, cli, action):
    code, reports = admin(node, cli, action)
    require(list(reports) == [SCHEMA] and reports[SCHEMA]["alternate_keys"] == 1,
            f"alternate-keys {action} reported other schemas: {reports!r}")
    return code, {name: reports[SCHEMA][name] for name in COUNTS}, reports[SCHEMA]["millis"]


def whole_home(node, cli):
    """1. The build under test writes a home whose index is whole."""
    system_seed(node, definition(SCHEMA, "Hash", FIELDS, {"by_bucket": RANGED}))
    for start in range(0, len(STAY), 100):
        v1.write_items(node, [item(key, "stay") for key in STAY[start:start + 100]])
    v1.write_items(node, [item("moved", "moved-from"), item("gone", "gone-from")])
    code, counts, _ = one(node, cli, "check")
    require(code == 0 and counts == WHOLE, f"a whole index did not check clean: {code} {counts!r}")
    require(through(node, "stay") == STAY and through(node, "moved-from") == ["moved"],
            "the build under test does not read its records through the key")


def damage(node):
    """2. The nightly writes records and no index rows."""
    for start in range(0, len(BORN), 100):
        v1.write_items(node, [item(key, "born") for key in BORN[start:start + 100]])
    v1.commit(node, [{"schema": SCHEMA, "op": "replace", "key": {"hash": "moved"},
                      "record": {"id": "moved", "bucket": "born", "value": "v2"},
                      "alternates": {"by_bucket": {"hash": "born", "range": "moved"}}}])
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": "gone"}}])


def check_and_rebuild(node, cli):
    """3 to 5. The build under test reports the damage, rebuilds, and reads."""
    code, counts, _ = one(node, cli, "check")
    require(code == 1 and counts == DAMAGED, f"the check did not report the three kinds of damage: {code} {counts!r}")
    refusal = through(node, "moved-from")
    require(isinstance(refusal, str) and "does not match its primary record" in refusal,
            "a read over a row of a changed record was not refused: " + repr(refusal))
    refusal = through(node, "gone-from")
    require(isinstance(refusal, str) and "missing a primary record" in refusal,
            "a read over a row of a deleted record was not refused: " + repr(refusal))
    require(through(node, "born") == [], "records written without rows were read through the key")
    require(through(node, "stay") == STAY, "the undamaged records were not read through the key")
    print(f"3. check before the rebuild, exit 1: {counts}; a read over a stale row is refused, and the 151 "
          "records without rows are not returned", flush=True)

    code, rebuilt, millis = one(node, cli, "rebuild")
    require(code == 0 and rebuilt == DAMAGED | {"rows_deleted": 2, "rows_written": 151},
            f"the rebuild did not repair the three kinds of damage: {code} {rebuilt!r}")
    code, again, _ = one(node, cli, "rebuild")
    require(code == 0 and again == CLEAN, f"a second rebuild changed the index: {code} {again!r}")
    code, counts, _ = one(node, cli, "check")
    require(code == 0 and counts == CLEAN, f"the check after the rebuild is not clean: {code} {counts!r}")
    code, reports = admin(node, cli, "check", schema=None)
    require(code == 0 and SCHEMA in reports, f"the check of every schema is not clean: {code} {reports!r}")
    print(f"4. rebuild: {rebuilt} in {millis} ms; a second rebuild deleted and wrote nothing; check exits 0",
          flush=True)

    require(through(node, "born") == BORN + ["moved"], "the rebuilt key does not return its records in order")
    require(through(node, "moved-from") == [] and through(node, "gone-from") == [],
            "a stale row survived the rebuild")
    require(through(node, "stay") == STAY, "the rebuild changed the undamaged records")
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": "moved"}}])
    require(through(node, "born") == BORN, "a delete after the rebuild left its row")
    code, counts, _ = one(node, cli, "check")
    require(code == 0 and counts == CLEAN | {"records": 450, "rows": 450},
            f"the index is not whole after a write that followed the rebuild: {code} {counts!r}")
    print("5. reads through the key return exactly the records, in order; a delete after the rebuild removed its row",
          flush=True)
    return rebuilt, millis


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    for name in ("build-under-test", "nightly"):
        (args.output / name).mkdir(parents=True)
    previous = fetch_release(args.output / "previous-builds", TAG)
    print(f"build without the index: {TAG}, commit {previous['source_git_oid']}, version {previous['version']}",
          flush=True)
    environment = {"EXEMEM_API_URL": "http://127.0.0.1:9"}
    node = Node(Path(args.daemon), args.revision, args.output / "build-under-test", environment=environment)
    old = Node(previous["daemon"], previous["source_git_oid"], args.output / "nightly", environment=environment)
    old.version_marker = previous["version"]
    old.home.rmdir()
    old.home = node.home
    cli = Path(args.cli)
    try:
        node.start()
        whole_home(node, cli)
        node.stop()
        print("1. the build under test wrote 302 records with one alternate key; check exits 0", flush=True)
        old.start()
        damage(old)
        old.stop()
        print(f"2. {TAG} opened the home, created 150 records, changed the address of one and deleted one",
              flush=True)
        node.start()
        rebuilt, millis = check_and_rebuild(node, cli)
    finally:
        # The nightly node shares the home of the other one: its own root goes first, the home last.
        try:
            old.close()
        finally:
            node.close()
    append_step_summary(
        "## A home damaged by a build without the alternate-key index is checked and rebuilt\n"
        f"Build without the index: `{TAG}`, source commit `{previous['source_git_oid']}`. "
        f"Build under test: `{args.revision}`.\n"
        f"The check reported {DAMAGED['missing_rows']} missing rows, 1 row without a record and 1 row not matching. "
        f"The rebuild deleted {rebuilt['rows_deleted']} rows and wrote {rebuilt['rows_written']} in {millis} ms. "
        "A second rebuild changed nothing, the check is clean, and reads through the key return exactly the "
        "records, in order.\n")
    print("Alternate-key index proof passed", flush=True)


if __name__ == "__main__":
    main()
