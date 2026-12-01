"""Part `keys` of personal_database_proof.py: alternate keys change on a schema that several devices hold.

One schema with two named keys whose values the app sends and thousands of records, on device A.
Devices B, C and D start from the recovery phrase. Only A declares; the others get each schema update
from the log, or with a snapshot. What runs, on real nodes and one reference relay:

K1. Add. B writes records that A applies before the mark exists. Then, with the relay stopped, B
    creates, replaces and deletes records, and A marks `state` afterwards. The relay comes back: A
    applies entries that were written before its mark, B applies the update and fills.
K2. Change. With the relay stopped, A gives the mark a new `order_by`, and B, which still holds the
    old mark, writes afterwards.
K3. Remove. A read through the field is refused on both devices.
K4. A named key becomes a marked field in one update.
K5. A snapshot in the middle of a fill. A marks several fields in one update and takes a snapshot.
    The cut counts as mid-fill only when A still reports a key `filling` after the snapshot is on the
    relay; otherwise the marks change again and the step repeats. C restores from that snapshot,
    replays no entry, and finishes the fill.
K6. A snapshot after the fill. D restores from it and has the entries with no key work to do.
K7. B was stopped before the update of K5. It starts after the relay dropped that entry.

After each step every device reads the same through each key as the order computed here from the
records (each part by its field's type, ties by the primary key), and the index check is clean
once the report shows every key ready: a check during a fill reports the rows still to come.

Real processes only. No switch of the daemon is set for this proof.
"""
import time

from harness import append_step_summary
import key_change_proof as kc
from personal_proof_key_reads import SCHEMA, clean, filled_lines, holds, key_states, ready, same, through
from personal_proof_nodes import wait
from record_runs import refused, require
import v1_records as v1

COUNT = 5000
KEPT = {"by_bucket": kc.RANGED}
ATTEMPTS = 3


# What a read gives in `via` -> (the field whose value is the hash, None for a sorted field; the order).
NAMED = {"by_bucket": ("bucket", "key"), "by_state": ("state", "key")}
ADDED = NAMED | {"state": ("state", "severity")}
CHANGED = NAMED | {"state": ("state", "newest")}
MARKED = {"by_bucket": ("bucket", "key"), "state": ("state", "severity")}
LARGEST = {"field": "updated", "order": "largest_first"}
# Two sets of marks for K5. Each differs from the other in four keys, so a repeat fills again.
MANY = (
    ({"state": {"alternate_key": {"order_by": [LARGEST]}},
      "bucket": {"alternate_key": {"order_by": ["severity", "updated"]}},
      "severity": {"sorted": "ascending"}, "updated": {"sorted": "largest_first"}, "id": {"sorted": "ascending"}},
     {"by_bucket": ("bucket", "key"), "state": ("state", "newest"), "bucket": ("bucket", "severity_oldest"),
      "severity": (None, "severity"), "updated": (None, "newest"), "id": (None, "key")}),
    ({"state": {"alternate_key": {"order_by": ["severity"]}},
      "bucket": {"alternate_key": {"order_by": [LARGEST]}},
      "severity": {"sorted": "largest_first"}, "updated": {"sorted": "ascending"}, "id": {"sorted": "ascending"}},
     {"by_bucket": ("bucket", "key"), "state": ("state", "severity"), "bucket": ("bucket", "newest"),
      "severity": (None, "severity_desc"), "updated": (None, "oldest"), "id": (None, "key")}),
)


def create(n, rows, names):
    key, record = kc.row(n)
    rows[key] = record
    return v1.create_item(SCHEMA, {"hash": key}, record, alternates=kc.sent(key, record, names))


def edits(b, rows, first, count, names):
    """B creates `count` records, moves three old ones to another state and deletes three: `count + 7` entries.

    Returns the key of its last entry and the keys it deleted.
    """
    old = sorted(rows)[first:first + 6]
    b.write([create(n, rows, names) for n in range(first + COUNT, first + COUNT + count)])
    for key in old[:3]:
        rows[key] = rows[key] | {"state": "held", "severity": 10}
        b.change([{"schema": SCHEMA, "op": "replace", "key": {"hash": key}, "record": rows[key],
                   "alternates": kc.sent(key, rows[key], names)}])
    for key in old[3:]:
        del rows[key]
        b.change([{"schema": SCHEMA, "op": "delete", "key": {"hash": key}}])
    key, record = kc.row(2 * COUNT + first)
    rows[key] = record
    b.write([v1.create_item(SCHEMA, {"hash": key}, record, alternates=kc.sent(key, record, names))])
    return key, old[3:]


def base(a, b, phrase, rows):
    """K0. A writes the records under two named keys; B starts from the phrase and a snapshot."""
    kc.declare(a.node, kc.BOTH, {})
    items = [create(n, rows, kc.BOTH) for n in range(COUNT)]
    for start in range(0, len(items), 500):
        a.write(items[start:start + 500])
    wait("A to upload the base records", a.synced_up, seconds=300)
    a.snapshot_now()
    restored = b.restore(phrase)
    b.start()
    counts = same((a, b), rows, {"by_state": NAMED["by_state"], "by_bucket": NAMED["by_bucket"]}, "K0")
    print(f"K0. base: A wrote {len(rows)} records under two named keys whose values the app sent; B restored "
          f"from the phrase (snapshot {restored['snapshot']['snapshot_seq']}, {restored['replayed']} entries "
          f"replayed) and reads the same; index {counts['device-a']}", flush=True)


def add_after_writes(relay, a, b, rows):
    """K1. Entries that were written before the mark: applied by A before it, and after it."""
    first, _ = edits(b, rows, 0, 60, kc.BOTH)
    wait("A to hold what B wrote before the mark, before A adds it", lambda: holds(a, first, rows[first]))
    relay.stop()
    last, deleted = edits(b, rows, 100, 150, kc.BOTH)
    time.sleep(1.5)
    began = time.monotonic()
    kc.declare(a.node, kc.BOTH, kc.BY_SEVERITY)
    wait("A to fill the new key with the relay stopped", lambda: ready(a, ADDED))
    fill_ms = round((time.monotonic() - began) * 1000)
    require(not holds(a, last, rows[last]), "A holds a record B wrote with the relay stopped")
    relay.start()
    wait("A to apply the entries B wrote before the mark", lambda: holds(a, last, rows[last]))
    require(all(holds(a, key, None) for key in deleted), "A did not apply a delete B wrote before the mark")
    counts = same((a, b), rows, ADDED, "K1")
    written = sorted(key for key in rows if key >= f"r{COUNT:05d}")
    for device in (a, b):
        found = {key for state in kc.STATES for key in through(device, "state", state)}
        require(set(written) <= found and not set(deleted) & found,
                f"K1: {device.name} does not find every record of B through the marked key")
    require("could not be applied" not in "\n".join(a.warnings(all_lines=True) + b.warnings(all_lines=True)),
            "a device logged an entry of another device that it could not apply")
    print(f"K1. add: B wrote {len(written)} records, 6 replaces and 6 deletes before A marked `state`. A applied "
          f"67 of those entries before its mark, and 157 after it (B wrote them and A then marked with the relay "
          f"stopped; A filled {len(rows)} records in {fill_ms} ms). A and B find every one of the {len(written)} "
          f"records through `state`, in typed order; index clean on both: {counts['device-a']}", flush=True)
    return {"records_of_b": len(written), "fill_ms_a": fill_ms, "index": counts["device-a"]}


def change_before_writes(relay, a, b, rows):
    """K2. The mark changes on A; B, which still holds the old mark, writes afterwards."""
    relay.stop()
    kc.declare(a.node, kc.BOTH, kc.NEWEST)
    time.sleep(1.5)
    last, _ = edits(b, rows, 300, 100, kc.BOTH)
    relay.start()
    wait("A to apply what B wrote under the old mark", lambda: holds(a, last, rows[last]))
    counts = same((a, b), rows, CHANGED, "K2")
    print(f"K2. change: A gave the mark a new order_by (updated, largest first) with the relay stopped; B wrote "
          f"107 entries afterwards under the old mark. Both read {len(rows)} records in the new typed order; "
          f"index clean on both: {counts['device-a']}", flush=True)
    return counts["device-a"]


def remove_then_named(a, b, rows):
    """K3 and K4. The mark is removed; then a named key is removed and its field marked in one update."""
    kc.declare(a.node, kc.BOTH, {})
    for device in (a, b):
        wait(f"{device.name} to drop the mark", lambda device=device: ready(device, NAMED))
        refused(lambda device=device: through(device, "state", "open"), "not declared")
        clean(device, rows, 2, "K3")
    print("K3. remove: a read through `state` is refused as an undeclared key on A and on B; index clean", flush=True)
    kc.declare(a.node, KEPT, kc.BY_SEVERITY)
    counts = same((a, b), rows, MARKED, "K4", cli=True)
    for device in (a, b):
        refused(lambda device=device: through(device, "by_state", "open"), "not declared")
    print(f"K4. named to marked: `by_state` removed and `state` marked in one update. A and B read the same "
          f"through `state` and through `by_bucket` (filled again at its new address); `lastdb admin "
          f"alternate-keys check` exits 0 on both: {counts['device-a']}", flush=True)
    return counts["device-a"]


def snapshot_in_fill(a, attempt):
    """Mark several fields in one update and take a snapshot. Returns the keys A still fills afterwards."""
    marks, reads = MANY[attempt % 2]
    kc.declare(a.node, KEPT, marks)
    deadline = time.monotonic() + 60
    while not a.synced_up():
        require(time.monotonic() < deadline, "A did not upload the schema update in 60 s")
        time.sleep(0.05)
    asked = time.monotonic()
    report = a.snapshot_now()
    states = key_states(a)
    filling = {name: state for name, state in states.items() if state["state"] == "filling"}
    return reads, report, filling, round((time.monotonic() - asked) * 1000), a.checkpoint()["writer_seq"]


def restored_in_fill(a, c, phrase, rows):
    """K5. C restores from a snapshot A took during a fill, and finishes the fill."""
    for attempt in range(ATTEMPTS):
        reads, report, filling, snapshot_ms, update_seq = snapshot_in_fill(a, attempt)
        if filling:
            break
        print(f"   K5 attempt {attempt + 1}: the fill ended before the snapshot was on the relay "
              f"({snapshot_ms} ms); the marks change and the step repeats", flush=True)
        clean(a, rows, len(reads), "K5 repeat")
    require(filling, f"no snapshot of {ATTEMPTS} was taken during a fill: raise COUNT")
    restored = c.restore(phrase)
    require(restored["snapshot"] and restored["snapshot"]["snapshot_seq"] == report["snapshot_seq"]
            and restored["replayed"] == 0, f"C did not restore from the snapshot alone: {restored!r}")
    c.start()
    first = key_states(c)
    seen = {name: state for name, state in first.items() if state["state"] == "filling"}
    counts = same((c, a), rows, reads, "K5", cli=True)
    lines = filled_lines(c)
    require(seen or lines, f"C shows no fill of its own: the report was {first!r} and its log names no fill")
    print(f"K5. snapshot during a fill: A marked {len(reads) - 1} fields in one update; {snapshot_ms} ms later "
          f"snapshot {report['snapshot_seq']} was on the relay and A still reported {filling!r}. C restored from "
          f"it and replayed {restored['replayed']} entries; its first report showed {seen!r}; it finished "
          f"({lines} fills logged by its daemon) and reads the same as A through {len(reads)} keys; `lastdb "
          f"admin alternate-keys check` exits 0 on both: {counts['device-c']}", flush=True)
    return reads, {"attempts": attempt + 1, "snapshot_ms": snapshot_ms, "a_filling_after_snapshot": filling,
                   "snapshot_seq": report["snapshot_seq"], "update_seq": update_seq,
                   "c_first_report": first, "c_fills_logged": lines, "index": counts["device-c"]}


def restored_after_fill(a, d, phrase, rows, reads, before):
    """K6. D restores from a snapshot A took after the fill: the entries are there, and no key work."""
    report = a.snapshot_now()
    require(report["snapshot_seq"] > before and report["uploaded_files"] > 0,
            f"A published no new snapshot after the fill: {report!r}")
    restored = d.restore(phrase)
    require(restored["snapshot"]["snapshot_seq"] == report["snapshot_seq"] and restored["replayed"] == 0,
            f"D did not restore from the snapshot alone: {restored!r}")
    d.start()
    first = key_states(d)
    work = v1.reply_body(d.node.call("/api/db/alternate-index", {"action": "check", "schema": SCHEMA},
                                     timeout=300))["alternate_index"]
    require(sorted(first) == sorted(reads) and all(state == {"state": "ready"} for state in first.values())
            and not work["work"] and not work["schemas"][0]["missing_rows"],
            f"D had key work after the restore: {first!r}, {work!r}")
    counts = same((d,), rows, reads, "K6", cli=True)
    require(filled_lines(d) == 0, "D filled a key after a restore from a snapshot taken after the fill")
    print(f"K6. snapshot after the fill: snapshot {report['snapshot_seq']} uploaded {report['uploaded_files']} "
          f"files though A signed no entry since the one before. D restored from it, replayed 0 entries, showed "
          f"every key ready and no key work at its first report, filled nothing, and reads the same as A: "
          f"{counts['device-d']}", flush=True)
    return {"snapshot_seq": report["snapshot_seq"], "uploaded_files": report["uploaded_files"],
            "index": counts["device-d"]}


def late_device(relay, a, b, rows, reads, update_seq):
    """K7. B was stopped before the update of K5 and starts after the snapshots."""
    floor = relay.stream_floor(a.database, a.device_id())
    b.start()
    counts = same((b,), rows, reads, "K7", cli=True)
    how = (f"the relay had dropped A's entries through {floor}, the update (entry {update_seq}) among them"
           if floor >= update_seq else f"the relay still held the update (entry {update_seq}; dropped through {floor})")
    print(f"K7. B, stopped before the update of K5, started after two snapshots; {how}. It reads the same as A "
          f"through {len(reads)} keys and `lastdb admin alternate-keys check` exits 0: {counts['device-b']}",
          flush=True)
    return {"update_dropped_from_relay": floor >= update_seq, "fills_logged": filled_lines(b),
            "index": counts["device-b"]}


def prove_keys(relay, a, b, c, d):
    """Part `keys`: K0 to K7."""
    report, rows, began, seconds = {}, {}, time.monotonic(), {}

    def timed(name, step, *arguments):
        started = time.monotonic()
        result = step(*arguments)
        seconds[name] = round(time.monotonic() - started)
        return result

    phrase = a.init()
    a.start()
    timed("base", base, a, b, phrase, rows)
    report["add"] = timed("add", add_after_writes, relay, a, b, rows)
    report["change"] = timed("change", change_before_writes, relay, a, b, rows)
    report["named_to_marked"] = timed("remove_and_named", remove_then_named, a, b, rows)
    wait("B to upload", b.synced_up)
    b.stop()
    reads, fill = timed("snapshot_in_fill", restored_in_fill, a, c, phrase, rows)
    report["snapshot_in_fill"] = fill
    report["snapshot_after_fill"] = timed(
        "snapshot_after_fill", restored_after_fill, a, d, phrase, rows, reads, fill["snapshot_seq"])
    report["late_device"] = timed("late_device", late_device, relay, a, b, rows, reads, fill["update_seq"])
    report["seconds"] = seconds | {"all": round(time.monotonic() - began)}
    print(f"   seconds of each step: {report['seconds']}", flush=True)
    summarize(report, len(rows), len(reads))
    return report


def summarize(report, records, keys):
    add, fill, after = report["add"], report["snapshot_in_fill"], report["snapshot_after_fill"]
    append_step_summary(
        "## Alternate keys changed on a schema that several devices hold\n"
        f"{records} records at the end, {keys} keys. **Entries from before a mark:** B wrote "
        f"{add['records_of_b']} records, with replaces and deletes, before A marked the field; A applied part of "
        "them before its mark and part after; both devices find every one through the marked key. Add, change of "
        "`order_by`, removal and a named key turned into a marked field: A and B read the same in typed order "
        f"after each, and the index check is clean on both ({add['index']} after the add). **Snapshot during a "
        f"fill:** after {fill['attempts']} attempt(s) A still reported {sorted(fill['a_filling_after_snapshot'])} "
        f"filling once the snapshot was on the relay; C restored from it with no entry to replay, finished the "
        f"fill ({fill['c_fills_logged']} fills logged) and equals A. **Snapshot after the fill:** D restored "
        f"snapshot {after['snapshot_seq']}, had no key work, filled nothing and equals A. B, stopped before the "
        f"last update, started afterwards and equals A (the relay had dropped the update: "
        f"{report['late_device']['update_dropped_from_relay']}). Seconds of each step: {report['seconds']}.\n")
