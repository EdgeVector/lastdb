#!/usr/bin/env python3
"""An alternate key is added, changed and removed on a schema that already holds records.

One schema with two named keys whose values the app sends (`by_bucket`, `by_state`) and thousands of
records. What runs, on one real node with synthetic records:

1. The base: every record is written with both key values. Reads and the index check are exact.
2. Gain: a schema update marks `state` as an alternate key ordered by `severity`. LastDB fills the key
   from the records. The schema report shows the key `filling`; a read through it sent at that moment
   waits and then answers with every record, in typed order; a read through another key does not
   wait. The time of the fill is printed.
3. Change: the mark gets a new `order_by` (`updated`, largest first). The node is killed during the
   fill and started again: the fill resumes from its saved place and finishes. Reads are exact in the
   new order, and no entry of the old order is left.
4. Lose: the mark is removed. A read through the field is refused as an undeclared key and its
   entries are deleted.
5. Publish from a node that holds the old schema: the manifest has `by_state` removed and `state` marked.
   `lastdb app publish --prepare` succeeds, prints a note that the node holds an older definition, and the
   declaration's access block carries the new definition ids, equal to what a second node reports after it
   declares the new schema. The first node is not changed.
6. A named key becomes a marked field in one update: `by_state` is removed and `state` is marked.
   The entries of `by_bucket`, which stays, move to their new address and are filled again. A write
   that still sends a `by_state` value is refused; a record written before the update, which still
   stores one, is replaced and deleted without it.

After each case the index check is clean with one row for each entry (the last one by
`lastdb admin alternate-keys check`, which exits 0), and the store has no work left: a work row goes only when a walk under its key found nothing more to do.

Real processes only. No switch of the daemon is set for this proof.
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from alternate_index_proof import admin  # noqa: E402
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import RANGED, refused, require  # noqa: E402
import v1_records as v1  # noqa: E402

APP = "keychange"
SCHEMA = f"{APP}/Item"
COUNT = 8000
STATES = ("open", "closed", "held")
BUCKETS = 5
TYPES = {"id": "String", "state": "String", "severity": "Integer", "updated": "DateTime", "bucket": "String"}
BOTH = {"by_bucket": RANGED, "by_state": RANGED}
BY_SEVERITY = {"state": {"alternate_key": {"order_by": ["severity"]}}}
NEWEST = {"state": {"alternate_key": {"order_by": [{"field": "updated", "order": "largest_first"}]}}}
START = datetime(2026, 11, 1, tzinfo=timezone.utc)


def schema_body(named, marks):
    """The schema in the field-object form, as an app's manifest lists it."""
    fields = {name: {"type": kind, "description": "Key change proof " + name} for name, kind in TYPES.items()}
    for name, mark in marks.items():
        fields[name] = fields[name] | mark
    return {"name": "Item", "schema_type": "Hash", "fields": fields,
            "record_keys": {"primary": {"kind": "hash"}, "alternates": named}}


def declare(node, named, marks):
    """Declare by the app route, as the installer does."""
    sys.path.insert(0, str(_OPS.parent / "release"))
    from stable_place import expand_manifest_schema
    body = schema_body(named, marks)
    return v1.reply_body(node.call("/api/apps/declare-schema", {"app_id": APP, "schema": expand_manifest_schema(body)}))


def row(n):
    key = f"r{n:05d}"
    updated = (START + timedelta(minutes=37 * n)).isoformat().replace("+00:00", "Z")
    return key, {"id": key, "state": STATES[n % 3], "severity": (n * 7) % 11, "updated": updated,
                 "bucket": f"b{n % BUCKETS}"}


def sent(key, record, names):
    values = {"by_bucket": {"hash": record["bucket"], "range": key}, "by_state": {"hash": record["state"], "range": key}}
    return {name: values[name] for name in names}


def through(node, via, hash_value):
    """Every key under one value through one alternate key, in order, 1000 to a page."""
    found, cursor = [], None
    while True:
        read = v1.range_read(SCHEMA, {"hash": hash_value}, via=via, limit=1000, cursor=cursor)
        page = v1.read_items(node, [read])[0]
        found.extend(item["key"]["hash"] for item in page["records"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return found


def ordered(rows, field, value, order):
    return [key for _, key in sorted((order(record), key) for key, record in rows.items() if record[field] == value)]


def key_state(node, name):
    listed = v1.reply_body(node.call("/api/schemas"))["schemas"]
    states = {entry["name"]: entry.get("key_states") or {} for entry in listed}.get(SCHEMA)
    require(states is not None, f"the node does not list {SCHEMA}")
    return states.get(name)


def found(node):
    """What the store holds for the schema, for the message of a failed requirement."""
    reply = v1.reply_body(node.call("/api/db/alternate-index", {"action": "check", "schema": SCHEMA}))
    return "the index check reports " + repr(reply["alternate_index"])


def settle(node, cli, rows, keys, label):
    """The store has no work left, and the index check is clean with one row for each entry.

    The check walks every record, so it runs once the report shows every key ready, and again
    only while a removal is still at work. `cli` is given for the last case: the command's exit code.
    """
    deadline = time.monotonic() + 240
    while True:
        listed = v1.reply_body(node.call("/api/schemas"))["schemas"]
        states = {entry["name"]: entry.get("key_states") or {} for entry in listed}[SCHEMA]
        filling = [name for name, state in states.items() if state["state"] != "ready"]
        if not filling:
            reply = v1.reply_body(node.call("/api/db/alternate-index", {"action": "check", "schema": SCHEMA},
                                            timeout=300))["alternate_index"]
            if not reply["work"]:
                break
        require(time.monotonic() < deadline, f"{label}: the store still has key work after 240 s: {filling!r}")
        time.sleep(0.5)
    report = reply["schemas"][0]
    if cli is not None:
        code, reports = admin(node, cli, "check", schema=SCHEMA)
        report = reports.get(SCHEMA) or {}
        require(code == 0, f"{label}: lastdb admin alternate-keys check exited {code}")
    damage = {name: report.get(name) for name in ("missing_rows", "rows_without_record", "rows_not_matching")}
    require(report.get("alternate_keys") == keys and report.get("records") == len(rows)
            and report.get("rows") == keys * len(rows) and not any(damage.values()),
            f"{label}: the check is not clean: {report!r}, expected {keys} keys of {len(rows)} rows")
    return report


def answered(node, via, value):
    """A read that is refused because the key is still filling after the wait is sent again."""
    deadline = time.monotonic() + 120
    while True:
        try:
            return through(node, via, value)
        except RuntimeError as error:
            if "alternate key filling" not in str(error) or time.monotonic() > deadline:
                raise


def exact(node, rows, via, field, values, order, label):
    for value in values:
        got, want = answered(node, via, value), ordered(rows, field, value, order)
        require(got == want and want, f"{label}: {via} {value} reads {len(got)} keys, expected {len(want)}; "
                f"first difference at {next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), None)}")


def by_severity(record):
    return record["severity"]


def newest(record):
    return -datetime.fromisoformat(record["updated"].replace("Z", "+00:00")).timestamp()


def by_key(_record):
    return 0


def gain(node, rows):
    """2. A mark is added: the key fills, a read through it waits, another key does not."""
    began = time.monotonic()
    declare(node, BOTH, BY_SEVERITY)
    before = key_state(node, "state")
    require(before and before["state"] == "filling",
            f"the report does not show the new key filling right after the update: {before!r}")
    asked = time.monotonic()
    page = v1.read_items(node, [v1.range_read(SCHEMA, {"hash": "b0"}, via="by_bucket", limit=100)])[0]
    other_ms = (time.monotonic() - asked) * 1000
    other = [item["key"]["hash"] for item in page["records"]]
    still = key_state(node, "state")
    require(still and still["state"] == "filling" and other == ordered(rows, "bucket", "b0", by_key)[:100],
            f"a read through another key did not answer exactly while the new key was filling: {still!r}")
    asked = time.monotonic()
    got = through(node, "state", "open")
    waited_ms = (time.monotonic() - asked) * 1000
    after = key_state(node, "state")
    filled_ms = (time.monotonic() - began) * 1000
    require(got == ordered(rows, "state", "open", by_severity),
            f"the read sent during the fill left records out or out of order: {len(got)} keys; "
            f"the key is now {after!r}; {found(node)}")
    require(after == {"state": "ready"}, f"the read answered while the key was still filling: {after!r}")
    exact(node, rows, "state", "state", STATES, by_severity, "after the gain")
    print(f"2. gain: `state` marked on {len(rows)} records. The report showed {before!r}; a read through "
          f"`by_bucket` answered in {other_ms:.0f} ms while it filled; the read through `state` sent during the "
          f"fill waited {waited_ms:.0f} ms and answered with every record in typed order; the key was ready "
          f"{filled_ms:.0f} ms after the update was sent", flush=True)
    return {"fill_ms": round(filled_ms), "waited_ms": round(waited_ms), "other_ms": round(other_ms)}


def kill(node):
    node.process.kill()
    node.process.wait(timeout=30)
    node.process = None
    node.log.close()
    node.log = None


def change(node, rows):
    """3. The mark changes; the node is killed during the fill and resumes."""
    declare(node, BOTH, NEWEST)
    deadline, seen = time.monotonic() + 60, None
    while not (seen and seen.get("records_done")):
        seen = key_state(node, "state")
        require(seen and seen["state"] == "filling" and time.monotonic() < deadline,
                f"the fill ended, or made no progress in 60 s, before the node could be killed in it: {seen!r}")
    kill(node)
    node.start()
    resumed = key_state(node, "state")
    require(resumed == {"state": "ready"} or resumed.get("records_done", 0) >= seen["records_done"],
            f"the fill started over after the kill: {seen!r} before, {resumed!r} after")
    exact(node, rows, "state", "state", STATES, newest, "after the change and the kill")
    require(key_state(node, "state") == {"state": "ready"}, "the key is not ready after the reads")
    print(f"3. change: new order_by (updated, largest first). The node was killed with the fill at {seen!r}; "
          f"after the start the report showed {resumed!r}; the fill finished and the reads are exact in the "
          "new order", flush=True)
    return {"killed_at": seen["records_done"], "total": seen.get("records_total")}


def lose(node):
    """4. The mark is removed: reads through the field are refused."""
    declare(node, BOTH, {})
    refused(lambda: through(node, "state", "open"), "not declared")
    require(key_state(node, "state") is None, "the report still lists the removed key")
    print("4. lose: the mark is removed; a read through `state` is refused as an undeclared key", flush=True)


NOTE = "the node holds an older definition; installing this version will update it"


def definition_ids(node):
    listed = v1.reply_body(node.call("/api/schemas?include_definition_ids=true"))["schemas"]
    return {entry["name"]: entry["definition_id"] for entry in listed}


def publish_from_old_node(node, cli, output, second_node):
    """5. `lastdb app publish --prepare` on a node that holds the old schema."""
    source = output / "app-source"
    source.mkdir()
    manifest = {"app_id": APP, "version": "1.0.0", "schemas": [schema_body({"by_bucket": RANGED}, BY_SEVERITY)],
                "access": {"read": [SCHEMA], "write": [SCHEMA], "extensions": []}}
    (source / "lastdb-app.json").write_text(json.dumps(manifest))
    for git in (["init", "-q"], ["remote", "add", "origin", f"https://github.com/EdgeVector/{APP}.git"], ["add", "."],
                ["-c", "user.name=proof", "-c", "user.email=proof@example.invalid", "-c", "commit.gpgsign=false",
                 "commit", "-qm", "proof"]):
        subprocess.run(["git", "-C", str(source), *git], check=True, env={"PATH": os.environ["PATH"], "HOME": str(output)})
    old = definition_ids(node)[SCHEMA]
    # The CLI reads the node at <home>/data/folddb.sock; the proof node listens on a shorter path.
    link = node.home / "data" / "folddb.sock"
    link.parent.mkdir(exist_ok=True)
    link.symlink_to(node.socket)
    prepared = output / "declaration.json"
    try:
        run = subprocess.run([str(cli), "--data-dir", str(node.home), "app", "publish", "--manifest",
                              str(source / "lastdb-app.json"), "--prepare", str(prepared)], capture_output=True,
                             text=True, timeout=120, check=False, env={"PATH": os.environ["PATH"], "HOME": str(output)})
    finally:
        link.unlink()
    require(run.returncode == 0, f"publish --prepare exited {run.returncode}: {run.stderr!r} {run.stdout!r}")
    require(f"{SCHEMA}: {NOTE}" in run.stderr, f"publish did not print the note for {SCHEMA}: {run.stderr!r}")
    declare(second_node, {"by_bucket": RANGED}, BY_SEVERITY)
    new = definition_ids(second_node)[SCHEMA]
    access = json.loads(prepared.read_text())["access"]
    require(new != old and access["read"] == {SCHEMA: new} and access["write"] == {SCHEMA: new},
            f"the declaration's access {access!r} is not the second node's new id {new!r} (old id {old!r})")
    require(definition_ids(node)[SCHEMA] == old, "publish --prepare changed the schema on the node")
    print(f"5. publish: a node holding the old schema ({old[:12]}) prepared a declaration for the manifest with "
          f"`by_state` removed and `state` marked. The note was printed. The access block names {new[:12]}, "
          "the id a second node reports after it declares the new schema", flush=True)


def named_to_marked(node, rows):
    """6. `by_state` is removed and `state` is marked in one update."""
    kept = {"by_bucket": RANGED}
    declare(node, kept, BY_SEVERITY)
    exact(node, rows, "state", "state", STATES, by_severity, "after the named key became a mark")
    exact(node, rows, "by_bucket", "bucket", [f"b{n}" for n in range(BUCKETS)], by_key, "after the named key left")
    refused(lambda: through(node, "by_state", "open"), "not declared")
    key, record = row(COUNT)
    old = v1.create_item(SCHEMA, {"hash": key}, record, alternates=sent(key, record, BOTH))
    refused(lambda: v1.write_items(node, [old]), "by_state is not an alternate key")
    v1.write_items(node, [v1.create_item(SCHEMA, {"hash": key}, record, alternates=sent(key, record, kept))])
    rows[key] = record
    # Two records written before the update still store a `by_state` value.
    first, second = row(0), row(1)
    moved = first[1] | {"state": "held", "bucket": "b3"}
    v1.commit(node, [{"schema": SCHEMA, "op": "replace", "key": {"hash": first[0]}, "record": moved,
                      "alternates": sent(first[0], moved, kept)}])
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": second[0]}}])
    rows[first[0]] = moved
    del rows[second[0]]
    exact(node, rows, "state", "state", STATES, by_severity, "after writes on old records")
    exact(node, rows, "by_bucket", "bucket", [f"b{n}" for n in range(BUCKETS)], by_key, "after writes on old records")
    print("6. named to marked: `by_state` removed and `state` marked in one update. Reads through `state` and "
          "through `by_bucket` (its entries moved and were filled again) are exact; a write that sends a "
          "`by_state` value is refused; a record that stored one was replaced, and another deleted", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    (args.output / "node").mkdir(parents=True)
    node = Node(Path(args.daemon), args.revision, args.output / "node", environment={"EXEMEM_API_URL": "http://127.0.0.1:9"})
    (args.output / "second").mkdir()
    second = Node(Path(args.daemon), args.revision, args.output / "second", environment={"EXEMEM_API_URL": "http://127.0.0.1:9"})
    cli = Path(args.cli)
    try:
        second.start()
        node.start()
        declare(node, BOTH, {})
        rows = dict(row(n) for n in range(COUNT))
        items = [v1.create_item(SCHEMA, {"hash": key}, record, alternates=sent(key, record, BOTH))
                 for key, record in rows.items()]
        for start in range(0, len(items), 500):
            v1.write_items(node, items[start:start + 500])
        exact(node, rows, "by_state", "state", STATES, by_key, "the base")
        settle(node, None, rows, 2, "the base")
        print(f"1. base: {len(rows)} records under two named keys whose values the app sent", flush=True)
        gained = gain(node, rows)
        settle(node, None, rows, 3, "after the gain")
        killed = change(node, rows)
        settle(node, None, rows, 3, "after the change")
        lose(node)
        settle(node, None, rows, 2, "after the loss")
        publish_from_old_node(node, cli, args.output, second)
        named_to_marked(node, rows)
        report = settle(node, cli, rows, 2, "after the named key became a mark")
    except BaseException:
        log = (args.output / "node" / "node.log").read_text(errors="replace").splitlines()
        print("\n".join(line[:400] for line in log if "lternate" in line or "WARN" in line or "ERROR" in line)[-6000:],
              flush=True)
        raise
    finally:
        try:
            second.close()
        finally:
            node.close()
    append_step_summary(
        "## An alternate key added, changed and removed on a schema with records\n"
        f"Build under test: `{args.revision}`. {COUNT} records. **Fill time: {gained['fill_ms']} ms for {COUNT} "
        f"records** (debug build, from the schema update to `ready`). A read through the key sent during the fill "
        f"waited {gained['waited_ms']} ms and answered with every record in typed order; a read through another "
        f"key answered in {gained['other_ms']} ms meanwhile. After a change of `order_by` the node was killed "
        f"with the fill at {killed['killed_at']} of {killed['total']} records; it resumed and finished. A removed "
        "mark is refused as an undeclared key. `lastdb app publish --prepare` on the node holding the old schema printed "
        "the older-definition note and wrote a declaration with the new definition ids, equal to a second node's. A named key became a marked field in one update, and the named key "
        "that stayed was filled again at its new address. After every case the index check was clean and the "
        f"store had no key work left; at the end {report['rows']} rows for {report['records']} records.\n")
    print("Key change proof passed", flush=True)


if __name__ == "__main__":
    main()
