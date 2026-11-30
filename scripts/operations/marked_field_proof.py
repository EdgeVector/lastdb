#!/usr/bin/env python3
"""Fields marked as alternate keys: LastDB computes the entries, and reads come back in typed order.

One schema, declared in the field-object form of an app manifest, marks four fields:

- `state`: an alternate key ordered by `severity` (an Integer), then `updated` (a DateTime, largest
  first, so newest first), then `title` (text that holds `#`).
- `title`: an alternate key with no order.
- `updated`: sorted, largest first. `severity`: sorted, ascending.

What runs, on one real node with synthetic records:

1. Declarations that must be refused are refused with their reason: a Float field as a key or as an
   order part, text ordered largest first, both marks on one field, an order part the schema does
   not have, a marked field with the name of a named key.
2. Writes send no key value. Every read through a marked field equals the order this script
   computes on its own from the records: the whole list, whole-part prefixes, typed bounds, pages
   with a cursor, and key-only pages. Numbers order as numbers (-5, 2, 10, 100), times by the instant
   whatever offset they are written with, ties by the primary key.
3. A replace moves the entry. A record with no value for the field or for a part has no entry. A
   delete removes the entry. A write that names a marked field in `alternates` is refused.
4. The same schema declared without the marks on a second node has the same `identity_hash` and the
   same `definition_id`: a mark is not part of the schema's identity.
5. After a restart the reads are the same, and `lastdb admin alternate-keys check` is clean with one
   row for each entry.

Real processes only. No key value is sent or stored on a record: the entries are computed.
"""
import argparse
from datetime import datetime
from pathlib import Path
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from alternate_index_proof import admin  # noqa: E402
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import refused, require  # noqa: E402
import v1_records as v1  # noqa: E402

APP = "markedproof"
SCHEMA = f"{APP}/Item"
TYPES = {"id": "String", "state": "String", "severity": {"OneOf": ["Integer", "Null"]},
         "updated": "DateTime", "title": "String", "weight": "Float", "note": "String"}
MARKS = {"state": {"alternate_key": {"order_by": ["severity", {"field": "updated", "order": "largest_first"},
                                                  "title"]}},
         "title": {"alternate_key": True},
         "updated": {"sorted": "largest_first"},
         "severity": {"sorted": "ascending"}}
SEVERITIES = [10, -5, 100, 2]
# The same instants written with three offsets: text order differs from time order.
STAMPS = ["2026-11-30T10:00:00Z", "2026-11-30T12:30:00+02:00", "2026-11-29T23:00:00-05:00",
          "2026-11-30T09:59:59.5Z", "2026-12-01T00:00:00+00:00"]
TITLES = ["a#b", "a", "a#", "b#a#c", "#"]


def schema(marks=None, types=None, alternates=None):
    fields = {name: {"type": kind, "description": "Marked field proof " + name}
              for name, kind in (types or TYPES).items()}
    for name, mark in (MARKS if marks is None else marks).items():
        fields[name] = fields.get(name, {"type": "String"}) | mark
    keys = {"primary": {"kind": "hash"}, "alternates": alternates or {}}
    return {"name": "Item", "schema_type": "Hash", "record_keys": keys, "fields": fields}


def declare(node, body):
    """Declare by the app route, in the field-object form, as an app's manifest does."""
    sys.path.insert(0, str(_OPS.parent / "release"))
    from stable_place import expand_manifest_schema
    body = {"app_id": APP, "schema": expand_manifest_schema(body)}
    return v1.reply_body(node.call("/api/apps/declare-schema", body))


def records():
    rows = {}
    for n in range(60):
        key = f"r{n:02d}"
        rows[key] = {"id": key, "state": ("open", "closed", "open#2")[n % 3], "severity": SEVERITIES[n % 4],
                     "updated": STAMPS[n % 5], "title": TITLES[(n // 2) % 5], "note": f"n{n}"}
    return rows


def instant(row):
    return datetime.fromisoformat(row["updated"].replace("Z", "+00:00")).timestamp()


def by_state(rows, state, keep=lambda row: True):
    """The order LastDB must give: severity as a number, newest first, title as text, then the key."""
    found = [(row["severity"], -instant(row), row["title"], key) for key, row in rows.items()
             if row.get("state") == state and row.get("severity") is not None and keep(row)]
    return [part[3] for part in sorted(found)]


def through(node, via, span, page=None, keys_only=False):
    """Every key of one read through a marked field, in order, by pages of `page`."""
    found, cursor = [], None
    while True:
        read = v1.range_read(SCHEMA, span, via=via, limit=page or 1000, cursor=cursor, keys_only=keys_only or None)
        reply = v1.read_items(node, [read])[0]
        found.extend(key["hash"] for key in reply["keys"]) if keys_only else found.extend(
            row["key"]["hash"] for row in reply["records"])
        cursor = reply.get("next_cursor")
        if cursor is None:
            return found


def refusals(node):
    """1. A declaration LastDB cannot compute or order is refused, with the reason."""
    cases = {
        "a Float field as a key": ({"weight": {"alternate_key": True}}, None, "Float or Number"),
        "a Float field as an order part": ({"state": {"alternate_key": {"order_by": ["weight"]}}}, None,
                                           "Float or Number"),
        "text ordered largest first": ({"title": {"sorted": "largest_first"}}, None, "largest_first needs"),
        "both marks on one field": ({"state": {"alternate_key": True, "sorted": "ascending"}}, None, "not both"),
        "an order part the schema does not have": ({"state": {"alternate_key": {"order_by": ["nope"]}}}, None,
                                                   "no field nope"),
        "a marked field named as a named key": ({"state": {"alternate_key": True}},
                                                {"state": {"kind": "hash"}}, "also names a key"),
    }
    for label, (marks, alternates, words) in cases.items():
        refused(lambda m=marks, a=alternates: declare(node, schema(marks=m, alternates=a)), words)
    print(f"1. refused at declaration, each with its reason: {', '.join(cases)}", flush=True)
    return len(cases)


def reads(node, rows, label):
    """2. Every read through a marked field equals the order computed here."""
    checks = 0
    for state in ("open", "closed", "open#2", "none"):
        want = by_state(rows, state)
        for got in (through(node, "state", {"hash": state}), through(node, "state", {"hash": state}, page=7),
                    through(node, "state", {"hash": state}, page=5, keys_only=True)):
            require(got == want, f"{label}: state {state} reads {got!r}, expected {want!r}")
            checks += 1
    spans = {
        "severity 2": ({"prefix": [2]}, lambda r: r["severity"] == 2),
        "severity 2 at one instant": ({"prefix": [2, "2026-11-30T10:30:00Z"]},
                                      lambda r: r["severity"] == 2 and instant(r) == instant({"updated": STAMPS[1]})),
        "severity from 2 up to 100": ({"start": [2], "end": [100]}, lambda r: 2 <= r["severity"] < 100),
        "severity from 10": ({"start": [10]}, lambda r: r["severity"] >= 10),
        "severity below 2": ({"end": [2]}, lambda r: r["severity"] < 2),
    }
    for name, (span, keep) in spans.items():
        got, want = through(node, "state", {"hash": "open"} | span, page=4), by_state(rows, "open", keep)
        require(got == want and want, f"{label}: {name} reads {got!r}, expected {want!r}")
        checks += 1
    for title in TITLES:
        got = through(node, "title", {"hash": title})
        want = sorted(key for key, row in rows.items() if row.get("title") == title)
        require(got == want, f"{label}: title {title!r} reads {got!r}, expected {want!r}")
        checks += 1
    newest = [key for _, key in sorted((-instant(row), key) for key, row in rows.items() if row.get("updated"))]
    require(through(node, "updated", {}, page=9) == newest, f"{label}: the sorted time field is out of order")
    day = [key for key in newest if instant(rows[key]) <= instant({"updated": "2026-11-30T10:30:00Z"})
           and instant(rows[key]) > instant({"updated": "2026-11-30T04:00:00Z"})]
    got = through(node, "updated", {"start": ["2026-11-30T10:30:00Z"], "end": ["2026-11-30T04:00:00Z"]})
    require(got == day and day, f"{label}: bounds on the sorted time field read {got!r}, expected {day!r}")
    numbers = [key for _, key in sorted((row["severity"], key) for key, row in rows.items()
                                        if row.get("severity") is not None)]
    require(through(node, "severity", {}, page=11) == numbers, f"{label}: the sorted number field is out of order")
    require(through(node, "severity", {"prefix": [10]}) == [key for key in numbers if rows[key]["severity"] == 10],
            f"{label}: a prefix on the sorted number field is wrong")
    return checks + 4


def changes(node, rows):
    """3. A replace moves the entry, a missing value leaves none, a delete removes it."""
    rows["r00"] = rows["r00"] | {"state": "closed", "severity": 100, "title": "moved#here"}
    rows["r01"] = {key: value for key, value in rows["r01"].items() if key != "severity"} | {"severity": None}
    rows["r02"] = {key: value for key, value in rows["r02"].items() if key not in ("state", "updated")}
    v1.commit(node, [{"schema": SCHEMA, "op": "replace", "key": {"hash": key}, "record": rows[key]}
                     for key in ("r00", "r01", "r02")])
    v1.commit(node, [{"schema": SCHEMA, "op": "delete", "key": {"hash": "r03"}}])
    del rows["r03"]
    require(through(node, "title", {"hash": "moved#here"}) == ["r00"], "the replaced record is not under its new title")
    require("r01" not in through(node, "state", {"hash": rows["r01"]["state"]})
            and "r01" in through(node, "title", {"hash": rows["r01"]["title"]}),
            "a record with no severity must have no entry under state and keep its entry under title")
    sent = v1.create_item(SCHEMA, {"hash": "sent"}, {"id": "sent", "state": "open"},
                          alternates={"state": {"hash": "open", "range": "x"}})
    refused(lambda: v1.write_items(node, [sent]), ("marked as an alternate key", "sends no value"))
    require(v1.read_items(node, [v1.point(SCHEMA, {"hash": "sent"})])[0]["records"] == [],
            "a refused write left a record")
    print("3. a replace moved its entry; a record with no value for a part has no entry under that key; a delete "
          "removed its entry; a write that sends a value for a marked field is refused", flush=True)


def entries(rows):
    """Rows the index holds: one for each record under each key it has every value for."""
    under_state = sum(1 for row in rows.values() if all(row.get(f) is not None for f in
                                                        ("state", "severity", "updated", "title")))
    return under_state + sum(1 for row in rows.values() for field in ("title", "updated", "severity")
                             if row.get(field) is not None)


def identity(node, twin):
    """4. The marks are not part of the schema's identity."""
    declared = declare(node, schema())
    plain = declare(twin, schema(marks={}))
    same = {name: declared.get(name) for name in ("identity_hash", "definition_id")}
    require(all(same.values()) and same == {name: plain.get(name) for name in same},
            f"the marks changed the identity: {declared!r} against {plain!r}")
    refused(lambda: declare(node, schema(marks=MARKS | {"note": {"alternate_key": True}})), "cannot yet fill")
    print(f"4. the schema with marks and the schema without have the same identity_hash and definition_id: {same}",
          flush=True)
    return same


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    for name in ("node", "twin"):
        (args.output / name).mkdir(parents=True)
    environment = {"EXEMEM_API_URL": "http://127.0.0.1:9"}
    node = Node(Path(args.daemon), args.revision, args.output / "node", environment=environment)
    twin = Node(Path(args.daemon), args.revision, args.output / "twin", environment=environment)
    try:
        node.start()
        refused_count = refusals(node)
        declare(node, schema())
        listed = v1.reply_body(node.call("/api/schemas?include_definition_ids=true"))["schemas"]
        marks = {row["name"]: row.get("field_keys") for row in listed}.get(SCHEMA)
        require(marks == MARKS, f"the node does not report the marks of {SCHEMA}: {marks!r}")
        rows = records()
        items = [v1.create_item(SCHEMA, {"hash": key}, row) for key, row in rows.items()]
        for start in range(0, len(items), 25):
            v1.write_items(node, items[start:start + 25])
        checks = reads(node, rows, "after the writes")
        print(f"2. {len(rows)} records written with no key value; {checks} reads through the marked fields are "
              "exact and in typed order (numbers as numbers, times by the instant, text with # whole, ties by "
              "the primary key), by pages and by keys only", flush=True)
        changes(node, rows)
        checks += reads(node, rows, "after the changes")
        twin.start()
        same = identity(node, twin)
        node.stop()
        node.start()
        checks += reads(node, rows, "after a restart")
        code, reports = admin(node, Path(args.cli), "check", schema=SCHEMA)
        report = reports.get(SCHEMA) or {}
        damage = {name: report.get(name) for name in ("missing_rows", "rows_without_record", "rows_not_matching")}
        require(code == 0 and report.get("alternate_keys") == 4 and report.get("records") == len(rows)
                and report.get("rows") == entries(rows) and not any(damage.values()),
                f"the check is not clean: exit {code}, {report!r}, expected {entries(rows)} rows")
        print(f"5. after a restart the reads are the same; check exits 0: {report['records']} records, "
              f"{report['rows']} rows under 4 keys, nothing missing or stale", flush=True)
    finally:
        try:
            twin.close()
        finally:
            node.close()
    append_step_summary(
        "## Fields marked as alternate keys: computed by LastDB, read in typed order\n"
        f"Build under test: `{args.revision}`. {refused_count} declarations LastDB cannot compute were refused. "
        f"{len(rows)} records were written with no key value; {checks} reads through four marked fields "
        "(whole lists, whole-part prefixes, typed bounds, pages, keys only) were exact and in typed order, "
        "before and after a replace, a delete and a restart. A write that sent a value was refused. "
        f"The marks do not change the identity (`{same['identity_hash'][:12]}`). The index check is clean: "
        f"{report['rows']} rows for {report['records']} records.\n")
    print("Marked field proof passed", flush=True)


if __name__ == "__main__":
    main()
