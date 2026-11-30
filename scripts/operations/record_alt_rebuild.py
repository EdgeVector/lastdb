"""The alternate-key index check and rebuild, on the daemon of record_home.py.

A home that ran a build without the index (#2043) wrote no `ak:` row for the
records it created, changed, or deleted. This proof makes those three kinds of
damage the same way: it restarts the daemon with the proof switch
`LASTDB_PROOF_SKIP_ALTERNATE_ROWS=1`, which makes the write path skip the index
rows, writes, and restarts without the switch. Then:

- `lastdb admin alternate-keys check` reports each kind and exits 1;
- a read through the key is refused where a stale row is, and misses the
  records that have no row;
- `lastdb admin alternate-keys rebuild` deletes the stale rows and writes the
  missing ones; a second rebuild changes nothing;
- the check is clean, and each read through the key returns exactly its
  records, in order, a page at a time.
"""
import json

import v1_records as v1
from record_named_databases import run_cmd
from record_runs import FIELDS, RANGED, definition, require, system_seed

SCHEMA = "RecordAltRebuild"
SWITCH = "LASTDB_PROOF_SKIP_ALTERNATE_ROWS"
STAY = [f"stay-{n:04d}" for n in range(300)]
BORN = [f"born-{n:04d}" for n in range(150)]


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


def admin(node, cli, action, *extra):
    """Run `lastdb admin alternate-keys <action>` for the schema. Return the exit code and its report."""
    result = run_cmd(node, cli, "admin", "alternate-keys", action, "--schema", SCHEMA, "--json", *extra)
    try:
        report = json.loads(result.stdout)["schemas"][0]
    except (ValueError, KeyError, IndexError) as error:
        raise RuntimeError(f"alternate-keys {action} printed no report: {result.stdout!r} {result.stderr!r}") from error
    require(report["schema"] == SCHEMA and report["alternate_keys"] == 1,
            f"alternate-keys {action} reported another schema: {report!r}")
    return result.returncode, report


def counts(report):
    return {name: report[name] for name in (
        "records", "rows", "missing_rows", "rows_without_record", "rows_not_matching",
        "rows_deleted", "rows_written")}


def restart(node, skip):
    node.stop()
    if skip:
        node.environment[SWITCH] = "1"
    else:
        node.environment.pop(SWITCH, None)
    node.start()


def exercise(node, cli):
    system_seed(node, definition(SCHEMA, "Hash", FIELDS, {"by_bucket": RANGED}))
    for start in range(0, len(STAY), 100):
        v1.write_items(node, [item(key, "stay") for key in STAY[start:start + 100]])
    v1.write_items(node, [item("moved", "moved-from"), item("gone", "gone-from")])
    code, report = admin(node, cli, "check")
    whole = {"records": 302, "rows": 302, "missing_rows": 0, "rows_without_record": 0,
             "rows_not_matching": 0, "rows_deleted": 0, "rows_written": 0}
    require(code == 0 and counts(report) == whole, f"a whole index did not check clean: {code} {report!r}")

    # The damage: the daemon writes records and no index rows.
    restart(node, skip=True)
    for start in range(0, len(BORN), 100):
        v1.write_items(node, [item(key, "born") for key in BORN[start:start + 100]])
    v1.commit(node, [{"schema": SCHEMA, "op": "replace", "key": {"hash": "moved"},
                      "record": {"id": "moved", "bucket": "born", "value": "v2"},
                      "alternates": {"by_bucket": {"hash": "born", "range": "moved"}}}])
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": "gone"}}])
    restart(node, skip=False)

    code, report = admin(node, cli, "check")
    damaged = {"records": 451, "rows": 302, "missing_rows": 151, "rows_without_record": 1,
               "rows_not_matching": 1, "rows_deleted": 0, "rows_written": 0}
    require(code == 1 and counts(report) == damaged,
            f"the check did not report the three kinds of damage: {code} {report!r}")
    refusal = through(node, "moved-from")
    require(isinstance(refusal, str) and "does not match its primary record" in refusal,
            "a read over a row of a changed record was not refused: " + repr(refusal))
    refusal = through(node, "gone-from")
    require(isinstance(refusal, str) and "missing a primary record" in refusal,
            "a read over a row of a deleted record was not refused: " + repr(refusal))
    require(through(node, "born") == [], "records written without rows were read through the key")
    require(through(node, "stay") == STAY, "the undamaged records were not read through the key")
    print(f"Alternate-key index check before the rebuild: {counts(report)}; a read over a stale row is refused, "
          "and the records without rows are not returned", flush=True)

    code, rebuilt = admin(node, cli, "rebuild")
    require(code == 0 and counts(rebuilt) == {**damaged, "rows_deleted": 2, "rows_written": 151},
            f"the rebuild did not repair the three kinds of damage: {code} {rebuilt!r}")
    code, again = admin(node, cli, "rebuild")
    clean = {"records": 451, "rows": 451, "missing_rows": 0, "rows_without_record": 0,
             "rows_not_matching": 0, "rows_deleted": 0, "rows_written": 0}
    require(code == 0 and counts(again) == clean, f"a second rebuild changed the index: {code} {again!r}")
    code, report = admin(node, cli, "check")
    require(code == 0 and counts(report) == clean, f"the check after the rebuild is not clean: {code} {report!r}")
    require(through(node, "born") == BORN + ["moved"], "the rebuilt key does not return its records in order")
    require(through(node, "moved-from") == [] and through(node, "gone-from") == [],
            "a stale row survived the rebuild")
    require(through(node, "stay") == STAY, "the rebuild changed the undamaged records")

    # A write after the rebuild keeps the index, and every schema in one call is clean.
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": "moved"}}])
    require(through(node, "born") == BORN, "a delete after the rebuild left its row")
    everything = run_cmd(node, cli, "admin", "alternate-keys", "check", "--json")
    require(everything.returncode == 0, "the check of every schema is not clean: " + everything.stdout + everything.stderr)
    names = [row["schema"] for row in json.loads(everything.stdout)["schemas"]]
    require(SCHEMA in names and "RecordById" in names, "the check of every schema missed a schema: " + repr(names))
    print(f"Alternate-key index rebuild: {counts(rebuilt)} in {rebuilt['millis']} ms; a second rebuild changed nothing; "
          f"the check is clean over {len(names)} schemas; reads through the key return exactly the records, in order",
          flush=True)
