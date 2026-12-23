"""Attribute generated-home diagnostic writes without counting a shared append twice."""

from collections import defaultdict
import gzip
import itertools
import json
import re


_IDS = itertools.count(1)
_LINE = re.compile(r"lastdb_commit event=([a-z_]+)((?: [a-z_]+=[0-9]+)+)")
_BACKGROUND = {"log_create", "switch", "seal", "merge"}


def set_id_range(start, stop):
    """Spawned Python clients each own a disjoint, bounded ID range on the same socket."""
    global _IDS
    _IDS = iter(range(start, stop))


def identify(headers, transport):
    """Use an opaque number unrelated to the record or request contents."""
    if transport is not None:
        transport["diagnostic_id"] = next(_IDS)
        headers["X-Request-Id"] = str(transport["diagnostic_id"])


def events(path):
    if path.stat().st_size > 256 * 1024 * 1024:
        raise ValueError("The diagnostic log exceeds 256 MiB")
    with path.open(errors="replace") as lines:
        for line in lines:
            if not line.startswith("lastdb_commit "):
                continue
            match = _LINE.fullmatch(line.strip())
            if not match:
                raise ValueError("Malformed diagnostic clock")
            values = {key: int(n) for key, n in (item.split("=") for item in match[2].split())}
            yield {"event": match[1], **values}


def end_us(row):
    return row["start_us"] + (row["duration_ns"] + 999) // 1000


def unique(rows, field):
    """An ambiguous identifier is unusable, even when the counts happen to agree."""
    index = {}
    for row in rows:
        k = row[field]
        index[k] = None if k in index else row
    return index


def link(turns, requests, admissions, appends):
    # The generated home has one store. Each accepted prefix is a contiguous sequence.
    # Keep only unique containment in *both* directions. Multi-frame turns stay unlinked.
    by_sequence = unique(requests, "seq")
    by_task = unique(admissions, "task")
    by_id = unique(admissions, "id")
    claims = defaultdict(list)
    for turn in turns:
        first = turn["last"] - turn["count"] + 1
        if not 1 <= turn["count"] <= 1024 or first < 1:
            raise ValueError("Invalid commit group in diagnostic")
        for seq in range(first, turn["last"] + 1):
            claims[seq].append(turn)
    containers = defaultdict(list)
    for turn in turns:
        hits = [i for i, row in enumerate(appends)
                if turn["start_us"] <= row["start_us"] and end_us(row) <= end_us(turn) + 1]
        for i in hits:
            containers[i].append(turn)
        if len(hits) == 1:
            turn["append_index"] = hits[0]
    for turn in turns:
        if "append_index" in turn and len(containers[turn["append_index"]]) != 1:
            del turn["append_index"]
    for row in requests:
        seq = row["seq"]
        if by_sequence.get(seq) is not row or len(claims[seq]) != 1:
            continue
        turn = claims[seq][0]
        if "append_index" not in turn:
            continue
        admission = by_task.get(row["task"])
        if not admission or by_id.get(admission["id"]) is not admission:
            continue
        if not (admission["start_us"] <= turn["start_us"] and end_us(turn) <= end_us(admission) + 1):
            continue
        row.update(diagnostic_id=admission["id"], permit_ns=admission["permit_ns"],
                   append_index=turn["append_index"], group_size=turn["count"])


def write_ids(output):
    """Only accept successful client write RPCs, including the write after a revision read."""
    ids = defaultdict(list)

    def add(sample):
        for rpc in sample.get("physical_requests", []):
            if rpc["path"] == "/app/write" and rpc.get("response_status") == 200:
                ids[sample["case"]].append(rpc.get("diagnostic_id"))

    speed = output / "samples.jsonl.gz"
    if speed.exists():
        with gzip.open(speed, "rt") as rows:
            for line in rows:
                add(json.loads(line))
    else:
        for sample in json.loads((output / "native-16-samples.json").read_text()):
            add(sample)
    return ids


def describe(case, records, ids):
    start, end = case["case_started_unix_us"], case["case_ended_unix_us"]
    grouped = defaultdict(list)
    for row in records:
        if row["start_us"] < end and end_us(row) > start:
            if row["event"] in _BACKGROUND or start <= row["start_us"] < end:
                grouped[row["event"]].append(row.copy())
    maintenance = [row for kind in sorted(_BACKGROUND) for row in grouped[kind]]
    appends = grouped["append"]
    for row in appends:
        row["overlap"] = sorted({op["event"] for op in maintenance
                                  if op["start_us"] < end_us(row) and end_us(op) > row["start_us"]})
        sync = row["sync_start_us"]
        stop = sync + (row["sync_ns"] + 999) // 1000
        row["sync_overlap"] = sorted({op["event"] for op in maintenance
                                       if op["start_us"] < stop and end_us(op) > sync})
    requests, turns, admissions = grouped["request"], grouped["turn"], grouped["admission"]
    link(turns, requests, admissions, appends)
    expected = case["phase_coverage"]["write_requests"]
    counter = case["phase_coverage"].get("commit_log")
    client_ids = set(ids)
    client_ids.discard(None)
    linked = len({row.get("diagnostic_id") for row in requests} & client_ids)
    complete = (linked == len(requests) == len(admissions) == expected
                and len(ids) == len(client_ids) == expected
                and sum(t["count"] for t in turns) == expected
                and counter is not None and counter["flushes"] == len(appends) == len(turns))
    return {"expected_writes": expected, "linked_writes": linked, "complete": complete,
            "physical_appends": appends, "turns": turns, "requests": requests,
            "admissions": admissions, "maintenance": maintenance}


def capture_timing(output, cases):
    """Only instrumented runs. Missing clocks on a historical binary stay unreported."""
    records = list(events(output / "node.log"))
    ids = write_ids(output) if records else {}
    data = {c["name"]: describe(c, records, ids[c["name"]]) for c in cases} if records else None
    (output / "commit-timing.json").write_text(json.dumps({
        "scope": "One append per physical frame. Intervals may overlap. "
                 "Join diagnostic_id to client physical_requests only inside one run.",
        "cases": data,
    }, separators=(",", ":")) + "\n")
