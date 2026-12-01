"""Steps 6 and 11 of personal_database_proof.py: fields marked as alternate keys, on every device.

The schema of step 6 marks `group` as an alternate key ordered by `note`, and marks `note` as sorted.
Only A declares the schema. No write sends a key value: each device computes the entries from the
records it holds, whether it received them entry by entry, restored them from a snapshot, or replayed
the whole log. This module reads through both marked fields on each device and requires:

- the order LastDB gives equals the order computed here from the records of that device (the note as
  text, then the primary key);
- every device reads the same as A;
- `lastdb admin alternate-keys check` exits 0 on each device, with nothing missing and nothing stale.
"""
from personal_proof_nodes import GAMMA, GROUPS
from record_runs import require
import v1_records as v1

MARKS = {"group": {"alternate_key": {"order_by": ["note"]}}, "note": {"sorted": "ascending"}}


def marked_view(device):
    """What this device reads through the marked fields, checked against its own records."""
    reads = [v1.range_read(GAMMA, {"hash": group}, via="group", limit=100) for group in GROUPS]
    reads.append(v1.range_read(GAMMA, {}, via="note", limit=100))
    try:
        pages = v1.read_items(device.node, reads)
    except RuntimeError as error:
        raise RuntimeError(f"{device.name}: a read through a marked field of {GAMMA} failed: {error}") from error
    for page, label in zip(pages, (*GROUPS, "sorted by note")):
        rows = [(row["record"]["note"], row["key"]["hash"]) for row in page["records"]]
        require(rows == sorted(rows), f"{device.name}: {label} is not in the order of the note and the key: {rows!r}")
        require(page.get("next_cursor") is None, f"{device.name}: {label} did not fit one page")
    for page, group in zip(pages, GROUPS):
        other = [row["key"]["hash"] for row in page["records"] if row["record"]["group"] != group]
        require(not other, f"{device.name}: records of another group under {group}: {other!r}")
    keys = [[row["key"]["hash"] for row in page["records"]] for page in pages]
    under_groups = sorted(key for page in keys[:len(GROUPS)] for key in page)
    require(under_groups == sorted(keys[-1]), f"{device.name}: the two marked fields disagree: {keys!r}")
    return {"groups": dict(zip(GROUPS, keys)), "by_note": keys[-1]}


def marked_seen(device):
    try:
        return marked_view(device)
    except RuntimeError:
        return None


def index_clean(device):
    """`lastdb admin alternate-keys check` on this device: exit 0, and the counts of the schema."""
    environment = {"LASTDB_HOME": str(device.node.home), "LASTDB_SOCKET_PATH": str(device.node.socket)}
    reply = device.run(["admin", "alternate-keys", "check", "--json", "--schema", GAMMA], env=environment)
    report = {row["schema"]: row for row in reply["schemas"]}[GAMMA]
    damage = [report[name] for name in ("missing_rows", "rows_without_record", "rows_not_matching")]
    require(not any(damage), f"{device.name}: the index check found damage: {report!r}")
    return {"records": report["records"], "rows": report["rows"]}


def marked_same(devices, wait, step):
    """Every device reads the same through the marked fields as the first, and its index is clean."""
    first = devices[0]
    expected = marked_view(first)
    require(expected["by_note"], f"{first.name} reads no record through the sorted field")
    for device in devices[1:]:
        wait(f"{device.name} to read the marked fields as {first.name}",
             lambda device=device: marked_seen(device) == expected)
    counts = {device.name: index_clean(device) for device in devices}
    require(len({tuple(count.items()) for count in counts.values()}) == 1,
            f"the devices hold different index rows: {counts!r}")
    names = ", ".join(device.name for device in devices)
    print(f"{step}. fields marked as alternate keys: {names} read the same {len(expected['by_note'])} records "
          f"through `group` (ordered by note) and through `note` (sorted), in typed order; no write sent a key "
          f"value; the index check is clean on each: {counts[first.name]}", flush=True)
    return {"records": len(expected["by_note"]), "index": counts[first.name]}
