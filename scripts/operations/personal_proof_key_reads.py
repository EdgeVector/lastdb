"""Reads and checks of part `keys` of the personal database proof (`personal_proof_keys.py`).

What a device reads through each alternate key is compared with the order computed here from the
records: each part by its field's type, ties by the primary key. The index check runs once the
schema report shows every key ready, because a check during a fill reports the rows still to come.
"""
from datetime import datetime
import json
import subprocess
import time

import key_change_proof as kc
from personal_proof_nodes import wait
from record_runs import held, require
import v1_records as v1

SCHEMA = kc.SCHEMA


def instant(record):
    return datetime.fromisoformat(record["updated"].replace("Z", "+00:00")).timestamp()


# The order of the records under one value of a key. The primary key breaks every tie.
ORDERS = {
    "key": lambda record: 0,
    "severity": lambda record: record["severity"],
    "severity_desc": lambda record: -record["severity"],
    "newest": lambda record: -instant(record),
    "oldest": instant,
    "severity_oldest": lambda record: (record["severity"], instant(record)),
}


def plain(record):
    """A record with its time as an instant: the node may write the same instant in another form."""
    return held(record) | {"updated": instant(record)}


def expected(rows, field, order):
    """The keys a read through one key returns for each value, in typed order."""
    found = {}
    for key, record in rows.items():
        found.setdefault(None if field is None else record[field], []).append((ORDERS[order](record), key))
    return {value: [key for _, key in sorted(pairs)] for value, pairs in found.items()}


def through(device, via, value, records=False):
    """Every key (or record) under one value through one key, in order. A refusal for a fill is read again."""
    span, found, cursor, deadline = ({} if value is None else {"hash": value}), [], None, time.monotonic() + 120
    while True:
        read = v1.range_read(SCHEMA, span, via=via, limit=1000, cursor=cursor, keys_only=None if records else True)
        try:
            page = v1.read_items(device.node, [read])[0]
        except RuntimeError as error:
            if "alternate key filling" not in str(error) or time.monotonic() > deadline:
                raise
            continue
        if records:
            found.extend((row["key"]["hash"], held(row["record"])) for row in page["records"])
        else:
            found.extend(key["hash"] for key in page["keys"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return found


def exact(device, rows, reads, label):
    """Every key of `reads` returns exactly the records of `rows`, in typed order, on this device."""
    for via, (field, order) in reads.items():
        for value, want in expected(rows, field, order).items():
            got = through(device, via, value)
            place = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), None)
            require(got == want, f"{label}: {device.name} reads {len(got)} keys through {via} {value!r}, expected "
                    f"{len(want)}; first difference at {place}")
    via, (field, _) = next(iter(reads.items()))
    for value in expected(rows, field, "key"):
        for key, record in through(device, via, value, records=True):
            require(plain(record) == plain(rows[key]),
                    f"{label}: {device.name} holds {record!r} for {key}, expected {rows[key]!r}")


def key_states(device):
    """`key_states` of the schema report: each key `ready` or `filling`. None while the schema is missing."""
    listed = v1.reply_body(device.node.call("/api/schemas"))["schemas"]
    return next((entry.get("key_states") or {} for entry in listed if entry["name"] == SCHEMA), None)


def ready(device, names):
    try:
        states = key_states(device)
    except RuntimeError as error:
        # A late device temporarily holds its database while installing the newest snapshot.
        # The surrounding wait retries this readiness read, but no other refusal is hidden.
        if (getattr(error, "status", None) == 503
                and '"code":"busy"' in str(error)
                and '"retryable":true' in str(error)
                and "it takes the newest snapshot of the database; ask again in a moment" in str(error)):
            return False
        raise
    return (states is not None and sorted(states) == sorted(names)
            and all(state["state"] == "ready" for state in states.values()))


def checked(device, cli):
    """One index check of the schema: the reply (`schemas`, `work`) and the exit code of the command.

    With `cli` the check is `lastdb admin alternate-keys check --json`; otherwise the route it calls.
    """
    if not cli:
        reply = v1.reply_body(device.node.call("/api/db/alternate-keys", {"action": "check", "schema": SCHEMA},
                                               timeout=300))
        return reply["alternate_index"], 0
    environment = device.cli_env() | {"LASTDB_HOME": str(device.node.home), "LASTDB_SOCKET_PATH": str(device.node.socket)}
    result = subprocess.run([str(device.cli), "admin", "alternate-keys", "check", "--json", "--schema", SCHEMA],
                            capture_output=True, text=True, timeout=600, check=False, env=environment)
    try:
        return json.loads(result.stdout), result.returncode
    except ValueError as error:
        raise RuntimeError(f"{device.name}: the check printed no report: {result.stdout!r} {result.stderr!r}") from error


def whole(device, reply, code, rows, keys, label):
    """The reply of a check is clean: exit 0, no damage, and one row for each key of each record."""
    report = reply["schemas"][0]
    damage = {name: report.get(name) for name in ("missing_rows", "rows_without_record", "rows_not_matching")}
    require(code == 0 and report.get("alternate_keys") == keys and report.get("records") == len(rows)
            and report.get("rows") == keys * len(rows) and not any(damage.values()),
            f"{label}: the check on {device.name} is not clean (exit {code}): {report!r}, expected {keys} keys of "
            f"{len(rows)} records")
    return {"records": report["records"], "rows": report["rows"], "check_ms": report.get("millis")}


def clean(device, rows, keys, label, cli=False):
    """No key work is left, and the index holds one row for each key of each record.

    With `cli` the check is `lastdb admin alternate-keys check`, which must exit 0.
    """
    deadline = time.monotonic() + 180
    while True:
        reply, code = checked(device, cli)
        if not reply["work"]:
            return whole(device, reply, code, rows, keys, label)
        require(time.monotonic() < deadline, f"{label}: {device.name} still has key work after 180 s: {reply['work']!r}")
        time.sleep(0.5)


def same(devices, rows, reads, label, cli=False, check=True):
    """Every device shows every key ready, reads `rows` through each key in typed order, and is clean."""
    for device in devices:
        wait(f"{label}: {device.name} to show the keys {sorted(reads)} ready",
             lambda device=device: ready(device, reads))
    counts = {}
    for device in devices:
        exact(device, rows, reads, label)
        counts[device.name] = clean(device, rows, len(reads), label, cli) if check else None
    return counts


def holds(device, key, record):
    """Whether this device holds exactly `record` at `key` (None: no record)."""
    try:
        found = v1.read_items(device.node, [v1.point(SCHEMA, {"hash": key})])[0]["records"]
    except RuntimeError:
        return False
    return (not found) if record is None else bool(found) and plain(found[0]["record"]) == plain(record)
