"""Correlate numbered isolated socket calls, host pressure and physical appends within a home."""

from bisect import bisect_left, bisect_right
from collections import defaultdict
import gzip
import json
from pathlib import Path
from statistics import mean
import threading
import time

from benchmarks.commit_timing import capture_timing

READ = ("accepted", "worker", "reserved", "parsed", "routed", "finished")
WRITE = (*READ[:4], "dispatch", "routed", "resumed", "finished")


class Pressure:
    """One sampler per mixed case. PSI is host-wide and only brackets the request."""

    def __init__(self, enabled):
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.collect, daemon=True) if enabled else None
        self.samples = []

    def snapshot(self):
        try:
            with Path("/proc/pressure/io").open() as stream:
                full = next(line for line in stream if line.startswith("full "))
            self.samples.append((time.time_ns() // 1000, int(full.rsplit("total=", 1)[1])))
            return True
        except (OSError, StopIteration, ValueError, IndexError):
            return False

    def collect(self):
        while not self.stop.wait(.01):
            if not self.snapshot():
                break

    def __enter__(self):
        if self.thread:
            self.snapshot()
            self.thread.start()

    def __exit__(self, *_):
        if self.thread:
            self.stop.set()
            self.thread.join(timeout=5)
            self.snapshot()

    def save(self, output, sequence):
        (output / f"pressure-{sequence}.json").write_text(json.dumps(self.samples) + "\n")


def clocks(path):
    result = {}
    if path.stat().st_size > 256 * 1024 * 1024:
        raise ValueError("Socket timing log exceeds 256 MiB")
    with path.open(errors="replace") as stream:
        for line in stream:
            if not line.startswith(("mixed_clock ", "write_clock ")):
                continue
            kind, *data = line.split()
            identifier, *ticks = map(int, data)
            fields = READ if kind == "mixed_clock" else WRITE
            if len(ticks) == len(fields) + 1:
                fields = (*fields, "headers")
            if identifier in result:
                raise ValueError("Reused socket timing ID")
            result[identifier] = dict(zip(fields, ticks, strict=True))
    return result


def bracket(pressure, start, end):
    lo = bisect_right(pressure, [start, float("inf")]) - 1
    hi = bisect_left(pressure, [end])
    if lo < 0 or hi >= len(pressure) or hi <= lo:
        return None
    elapsed = pressure[hi][0] - pressure[lo][0]
    delta = pressure[hi][1] - pressure[lo][1]
    if elapsed <= 0 or delta < 0:
        return None
    return {"window_us": elapsed, "host_io_full_us": delta}


def stages(rpc, ticks):
    if not ticks:
        return None
    t = ticks
    points = {"accept": t["accepted"] - rpc["start_us"], "queue": t["worker"] - t["accepted"],
              "admission": t["reserved"] - t["worker"], "receive": t["parsed"] - t["reserved"],
              "route": t["routed"] - t["parsed"], "finish": t["finished"] - t.get("resumed", t["routed"]),
              "client": rpc["end_us"] - t["finished"]}
    if "headers" in t:
        points.update(headers=t["headers"] - t["reserved"], body=t["parsed"] - t["headers"])
    if "dispatch" in t:
        points.update(dispatch=t["dispatch"] - t["parsed"], route=t["routed"] - t["dispatch"],
                      resume=t["resumed"] - t["routed"])
    return points


def overlaps(appends, start, stop):
    # Ordered log frames do not overlap. Look back one frame for a sync already underway.
    first = max(0, bisect_left(appends, start, key=lambda a: a["start_us"]) - 1)
    intervals = []
    for i in range(first, len(appends)):
        a = appends[i]
        if a["start_us"] >= stop:
            break
        shared = {}
        for field in ("write", "sync"):
            at = a[field + "_start_us"]
            amount = min(stop, at + a[field + "_ns"] / 1000) - max(start, at)
            if amount > 0:
                shared[field + "_us"] = amount
        if shared:
            intervals.append({"append_index": i, **shared})
    return intervals


def correlate(path, samples, counter, ticks, commits):
    pressure = json.loads((path / f"pressure-{counter['sequence']}.json").read_text())
    requests = {r["diagnostic_id"]: r for r in commits["requests"] if "diagnostic_id" in r} if commits else {}
    appends = commits["physical_appends"] if commits else []
    rows = []
    for sample in samples:
        rpc = sample["physical_requests"][-1]
        k = rpc["diagnostic_id"]
        start, end = rpc["start_us"], rpc["end_us"]
        row = {"id": k, "kind": sample["kind"], "elapsed_ms": sample["elapsed_ms"],
               "stages_us": stages(rpc, ticks.get(k)), "pressure": bracket(pressure, start, end),
               "overlapping_appends": overlaps(appends, start, end) if commits else None,
               "own_append": requests.get(k, {}).get("append_index")}
        rows.append(row)
    if len(rows) != counter["requests"] or len({r["id"] for r in rows}) != len(rows):
        raise ValueError("Incomplete or duplicate mixed request IDs")
    summary = {"requests": len(rows), "timed": sum(r["stages_us"] is not None for r in rows),
               "host_pressure": sum(r["pressure"] is not None for r in rows),
               "linked_writes": commits["linked_writes"] if commits else None,
               "complete_log": commits["complete"] if commits else None}
    if commits:
        summary.update(physical_appends=len(appends), **{
            name + "_ms": sum(a[name + "_ns"] for a in appends) / 1e6 for name in ("sync", "write")})
    for kind in ("read", "write"):
        group = [r for r in rows if r["kind"] == kind]
        threshold = sorted(r["elapsed_ms"] for r in group)[(95 * len(group) - 1) // 100]
        slow = [r["stages_us"] for r in group if r["elapsed_ms"] >= threshold and r["stages_us"]]
        summary[kind] = {"p95_ms": threshold, "timed_tail": len(slow),
                         "mean_tail_ms": {s: mean(r[s] for r in slow) / 1000
                                          for s in sorted(slow[0]) if all(s in r for r in slow)} if slow else None}
    return rows, summary


def capture_mixed(output):
    metrics = json.loads((output / "metrics.json").read_text())
    cases = {name: dict(m, name=name) for name, m in metrics.items()
             if "phase_coverage" in m and name + "/read" in metrics}
    if not cases:
        return {}
    log = output / "commit-timing.json"
    if not log.exists():
        capture_timing(output, list(cases.values()))
    commits = json.loads(log.read_text())["cases"] or {}
    ticks = clocks(output / "node.log")
    samples = defaultdict(list)
    with gzip.open(output / "samples.jsonl.gz", "rt") as stream:
        for line in stream:
            sample = json.loads(line)
            if sample["case"] in cases:
                samples[sample["case"]].append(sample)
    summary = {}
    with gzip.open(output / "mixed-timing.jsonl.gz", "wt") as stream:
        for name, case in cases.items():
            rows, summary[name] = correlate(output, samples[name], case, ticks, commits.get(name))
            for row in rows:
                stream.write(json.dumps({"case": name, **row}, separators=(",", ":")) + "\n")
    (output / "mixed-timing.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary
