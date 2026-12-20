#!/usr/bin/env python3
"""Run the full speed recipe with and without caller-supplied rows on one verified binary."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
import re
import signal
import threading
import time
from types import SimpleNamespace

from node import Node, file_hash, publish_summary, save
from benchmarks.drafts import KnownRows, MAX_RETRIES
from report import compare
from run import host_details, interrupted, measure, recipe_for
from workload import (SCHEMA, Workload, describe, fields, read_request, read_rows, record_key,
                      seed_schema, write_request)
import v1_records as v1

MODES = {"baseline": "read_first", "candidate": "reuse"}


def point_rows(node, keys):
    rows = []
    for start in range(0, len(keys), v1.READ_LIMIT):
        group = keys[start:start + v1.READ_LIMIT]
        result = node.call("/app/read", read_request(group))[0]
        page = read_rows(result)
        if [row["key"] for row in page] != [record_key(n) for n in group]:
            raise ValueError("Incomplete set of shared edit keys")
        rows.extend(page)
    return rows


def competing_results(samples, keys, elapsed):
    """A losing writer can re-read the committed view before its competitor publishes."""
    pairs = {n: {} for n in keys}
    recovered = []
    for sample in samples:
        n, field, retries = sample["index"], sample["field"], sample["retries"]
        if n not in pairs or field not in ("title", "body") or field in pairs[n]:
            raise ValueError("Overlapping or unidentified field edit")
        if not 0 <= retries <= MAX_RETRIES:
            raise ValueError("Out-of-bounds competing edit retry count")
        calls = sample["physical_requests"]
        expected = [("write", 409), ("read", 200)] * retries + [("write", 200)]
        actual = [(r["path"].rsplit("/", 1)[-1], r["response_status"]) for r in calls]
        if actual != expected or any(r.get("revision_conflict") is not True for r in calls[:-1:2]):
            raise ValueError("Unexpected competing edit RPCs")
        pairs[n][field] = sample
        if retries:
            recovered.append(sample)
    revisions = {}
    for n, edits in pairs.items():
        retried = [s for s in edits.values() if s["retries"]]
        if len(edits) != 2 or len(retried) != 1:
            raise ValueError("Each key needs a first-try edit and one successful competing edit")
        revisions[n] = retried[0]["acknowledged"]
    metrics = describe(samples, elapsed)
    metrics.update(recovered_edits=len(recovered), refreshes=sum(s["retries"] for s in recovered),
                   repeated_conflicts=sum(s["retries"] > 1 for s in recovered),
                   retry_p95_ms=describe(recovered, elapsed)["p95_ms"])
    return metrics, revisions


def shared_edits(binary, revision, output):
    """Time two clients editing different fields from independent snapshots of the same records."""
    output.mkdir()
    node = Node(binary, revision, output, record_protocol=True)
    keys = range(256)
    barrier = threading.Barrier(3, timeout=60)

    def worker(field, known):
        samples = []
        barrier.wait()
        for n in keys:
            body = {"mutations": [v1.replace_item(SCHEMA, record_key(n), {field: fields(n, "edited")[field]})]}
            transport = {}
            reply, elapsed, _ = node.call("/app/write", body, known_rows=known, transport=transport)
            Workload.validate_write(reply, 1)
            samples.append({"elapsed_ms": elapsed, "records": 1, "field": field, "index": n,
                            "acknowledged": reply["revisions"][0], **transport})
        return samples

    try:
        node.start()
        seed_schema(node)
        for first in (0, 128):
            reply = node.call("/app/write", write_request(keys[first:first + 128], "seed", True))[0]
            Workload.validate_write(reply, 128)
        writers = {field: KnownRows(len(keys)) for field in ("title", "body")}
        for known in writers.values():
            known.remember(SCHEMA, point_rows(node, keys))
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(worker, *entry) for entry in writers.items()]
            start = time.perf_counter()
            barrier.wait()
            samples = [s for future in futures for s in future.result()]
            elapsed = time.perf_counter() - start
        save(output / "shared-samples.json", samples)
        metrics, revisions = competing_results(samples, keys, elapsed)
        node.stop()
        node.start()
        for n, row in zip(keys, point_rows(node, keys), strict=True):
            if fields(n, "edited") != row["record"] or row["revision"] != revisions[n]:
                raise ValueError("Competing edits did not survive restart")
        return metrics
    finally:
        node.close()


def count_calls(path, reuse):
    totals = {"updates": 0, "reads_for_updates": 0, "ordinary_reads": 0, "inserts": 0}
    with gzip.open(path / "samples.jsonl.gz", "rt") as stream:
        for line in stream:
            row = json.loads(line)
            calls = row["physical_requests"]
            if row["kind"] == "read":
                totals["ordinary_reads"] += 1
                expected = ["read"]
            elif row["case"].startswith("insert/"):
                totals["inserts"] += 1
                expected = ["write"]
            else:
                totals["updates"] += 1
                expected = [] if reuse else ["read"] * len(range(0, row["records"], v1.READ_LIMIT))
                totals["reads_for_updates"] += len(expected)
                expected.append("write")
            if ([r["path"].rsplit("/", 1)[-1] for r in calls] != expected
                    or any(r["response_status"] != 200 for r in calls)):
                raise ValueError(f"Unexpected RPCs in {row['case']} on disjoint keys")
    if not all(totals[k] for k in ("updates", "ordinary_reads", "inserts")):
        raise ValueError("Missing client measurements")
    return totals


def paired(output, binary, revision, data):
    recipe = data["recipe"]
    content = set()
    for pair in range(recipe["pairs"]):
        for label in (("baseline", "candidate") if pair % 2 == 0 else ("candidate", "baseline")):
            path = output / f"pair-{pair}-{label}"
            path.mkdir()
            reuse = label == "candidate"
            print(f"Starting {path.name} with client {MODES[label]}", flush=True)
            entry = {"pair": pair, "label": label, "mode": MODES[label], "directory": path.name,
                     **measure(binary, revision, dict(recipe, reuse_rows=reuse), path, 0)}
            data["runs"].append(entry)
            save(output / "benchmark.json", data)
            if not entry["complete"]:
                raise RuntimeError(entry["error"])
            entry["calls"] = count_calls(path, reuse)
            readback = json.loads((path / "readback.json").read_text())
            if readback["records"] != 256 or readback["verified_revisions"] != reuse:
                raise ValueError("Incomplete readback")
            content.add(readback["sha256"])
    if len(content) != 1:
        raise ValueError("Final records differ across runs")


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise ValueError("Run client comparisons on a hosted GitHub Actions runner")
    output = Path(os.environ["BENCH_OUTPUT"]).resolve(strict=True)
    if output.parent != Path(os.environ["RUNNER_TEMP"]).resolve(strict=True):
        raise ValueError("Use the external runner result directory")
    driver, revision, profile = (os.environ[k] for k in ("DRIVER_SHA", "CANDIDATE_SHA", "BENCH_PROFILE"))
    if profile not in ("standard", "nightly") or not all(re.fullmatch("[0-9a-f]{40}", s) for s in (driver, revision)):
        raise ValueError("Invalid comparison profile or source")
    binary = Path(os.environ["BENCH_BINARY_ROOT"]) / revision / "lastdbd"
    signal.signal(signal.SIGTERM, interrupted)
    recipe = recipe_for(SimpleNamespace(profile=profile, pairs=4, native_timing=False, growth_only=False,
                                        disk_budget_only=False, baseline_workers=0, candidate_workers=0))
    recipe.update(reuse_rows={"baseline": False, "candidate": True}, verify_updates=True)
    data = {"revision": revision, "driver_revision": driver, "sha256": file_hash(binary),
            "profile": profile, "recipe": recipe, "host": host_details(), "runs": [], "complete": False}
    paired(output, binary, revision, data)
    results = compare(output, data)
    save(output / "comparison.json", results)
    shared = shared_edits(binary, revision, output / "shared")
    data.update(shared=shared, complete=True)
    save(output / "benchmark.json", data)
    lines = ["# Reading first vs reusing complete records", "",
             f"Same candidate `{revision}` · four alternating {profile} pairs. Median round p95 in milliseconds.",
             f"Two writers edited {shared['requests']} fields. {shared['recovered_edits']} edits needed "
             f"{shared['refreshes']} refreshes. {shared['repeated_conflicts']} edits retried more than once. "
             f"Refresh p95 was {shared['retry_p95_ms']:.3f} ms. Both fields survived restart.", "",
             "| Case | Read first | Reuse | Change |", "|---|---:|---:|---:|"]
    for case, row in results.items():
        lines.append(f"| {case} | {row['baseline']['p95_ms']:.3f} | {row['candidate']['p95_ms']:.3f} | "
                     f"{row['changes_percent']['p95_ms']:+.1f}% |")
    publish_summary(output, "\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
