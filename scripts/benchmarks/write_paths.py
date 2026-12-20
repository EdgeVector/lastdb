#!/usr/bin/env python3
"""Measure three ways to write the same generated payload on an isolated CI candidate."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import itertools
import json
import math
import os
from pathlib import Path
import re
import signal
from statistics import fmean, median
import sys
import threading
import time

from node import Node, file_hash, publish_summary, save
from phases import capture_phases, read_snapshot
from run import host_details, interrupted
from workload import SCHEMA, Workload, describe, fields, read_rows, record_key, seed_schema
import v1_records as v1

MODES = ("insert", "known", "refresh")
SIZES = {"paths10": 10_000, "paths100": 100_000}
CASES = ((1, 1), (4, 1), (16, 1), (32, 1), (1, 128))
HOT = 256


def read_current(node, numbers, calls):
    """Fetch one record per key in input order. Retain only timing metadata in samples."""
    rows = []
    for start in range(0, len(numbers), v1.READ_LIMIT):
        group = numbers[start:start + v1.READ_LIMIT]
        body = v1.contract.read_request([v1.point(SCHEMA, record_key(n)) for n in group])
        reply = exchange(node, "read", body, calls)
        page = read_rows(reply)
        if len(page) != len(group) or any(r["key"] != record_key(n) for r, n in zip(page, group)):
            raise ValueError("Expected exactly one record per requested key in order")
        rows.extend((r["record"], r["revision"]) for r in page)
    return rows


def exchange(node, operation, body, calls):
    transport = {}
    reply, _, _ = node.call("/app/" + operation, body, transport=transport)
    if transport["rpc_count"] != 1 or transport["retries"]:
        raise ValueError("Unexpected implicit read or retry")
    rpc, = transport["physical_requests"]
    if rpc["response_status"] != 200 or not rpc["path"].endswith("/" + operation):
        raise ValueError("Unexpected write-path exchange")
    calls.append(rpc["latency_ms"])
    return reply


def measure_request(node, mode, latest, numbers, edits):
    """One common outer timer, including record assembly, socket exchanges and reply decoding."""
    calls = []
    start = time.perf_counter_ns()
    if mode == "insert":
        values = edits
        items = [v1.create_item(SCHEMA, record_key(n), v) for n, v in zip(numbers, values)]
    else:
        previous = (read_current(node, numbers, calls) if mode == "refresh"
                    else [latest[n] for n in numbers])
        values = [{**row, **edit} for (row, _), edit in zip(previous, edits)]
        items = [v1.replace_item(SCHEMA, record_key(n), value, revision=rev)
                 for n, value, (_, rev) in zip(numbers, values, previous)]
    reply = exchange(node, "write", v1.contract.write_request(items), calls)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    count = len(numbers)
    reads = math.ceil(count / v1.READ_LIMIT) if mode == "refresh" else 0
    if len(calls) != reads + 1 or reply.get("status") != "applied":
        raise ValueError("Unexpected RPC count or unapplied mutation")
    Workload.validate_write(reply, count)
    if mode == "refresh" and previous != [latest[n] for n in numbers]:
        raise ValueError("The fresh read differs from the previously acknowledged record")
    for n, v, revision in zip(numbers, values, reply["revisions"]):
        latest[n] = (v, revision)
    return {"kind": "write", "records": count, "elapsed_ms": elapsed, "reads": reads,
            "read_ms": sum(calls[:-1]), "write_ms": calls[-1], "read_calls_ms": calls[:-1]}


def prepare(mode, records, clients, batch, sequence, first):
    # A client owns every reuse of a key. Generate the payload before either update timer.
    count = 128 if batch > 1 else (512 if records == 10_000 else 1024)
    jobs = [[] for _ in range(clients)]
    if HOT % (clients * batch) or count % clients:
        raise ValueError("The workload would mix key ownership or unbalance clients")
    for index in range(count):
        offset = first + index * batch if mode == "insert" else records - HOT + index * batch % HOT
        numbers = range(offset, offset + batch)
        tag = f"edit-{sequence:02d}-{index:06d}"
        edits = [fields(n, tag) for n in numbers]
        if mode != "insert":
            edits = [{k: v[k] for k in ("title", "body")} for v in edits]
        jobs[index % clients].append((numbers, edits))
    return jobs


def measure_case(node, mode, latest, sequence, clients, batch, jobs, stream):
    barrier = threading.Barrier(clients + 1, timeout=60)

    def worker(client):
        rows = []
        barrier.wait()
        for index, (numbers, edits) in enumerate(jobs[client]):
            sample = measure_request(node, mode, latest, numbers, edits)
            rows.append(dict(sample, client=client, index=index))
        return rows

    name = f"{clients}x{batch}"
    before = read_snapshot(node)
    with ThreadPoolExecutor(max_workers=clients) as pool:
        tasks = [pool.submit(worker, client) for client in range(clients)]
        start = time.perf_counter()
        barrier.wait()
        samples = [s for task in tasks for s in task.result()]
        wall = time.perf_counter() - start
    scope = capture_phases(node, node.output, name, sequence, samples, before)
    if not scope["complete"] or not scope["commit_log"] or not scope["commit_log"]["flushes"]:
        raise ValueError("Incomplete write counts or missing physical append measurements")
    metrics = describe(samples, wall)
    for key in ("elapsed_ms", "read_ms", "write_ms"):
        metrics["mean_" + key] = fmean(s[key] for s in samples)
    metrics["read_rpcs"] = sum(s["reads"] for s in samples)
    for sample in samples:
        stream.write(json.dumps(dict(sample, case=name)) + "\n")
    return {"case": name, "clients": clients, "batch": batch, "metrics": metrics,
            "phase_coverage": scope}


def seed(node, records):
    seed_schema(node)
    for first in range(0, records, 128):
        items = [v1.create_item(SCHEMA, record_key(n), fields(n, "seed"))
                 for n in range(first, min(first + 128, records))]
        reply = node.call("/app/write", v1.contract.write_request(items))[0]
        Workload.validate_write(reply, len(items))
    if node.call("/api/db/flush", method="POST")[0].get("durable") is not True:
        raise ValueError("The generated seed did not flush")
    node.stop()
    node.start()
    numbers = range(records - HOT, records)
    rows = read_current(node, numbers, [])
    if any(v != fields(n, "seed") or not rev for n, (v, rev) in zip(numbers, rows)):
        raise ValueError("The restarted seed differs from the generated records")
    return dict(zip(numbers, rows))


def verify(node, latest):
    keys = sorted(latest)
    for start in range(0, len(keys), v1.READ_LIMIT):
        numbers = keys[start:start + v1.READ_LIMIT]
        if read_current(node, numbers, []) != [latest[n] for n in numbers]:
            raise ValueError("Record or revision differs after restart")


def measure_home(output, binary, revision, records, round_index, mode):
    directory = output / f"round-{round_index}-{mode}"
    directory.mkdir()
    node = Node(binary, revision, directory, record_protocol=True)
    cases = []
    try:
        node.start()
        latest = seed(node, records)
        first = records
        order = round_index % len(CASES)
        with gzip.open(directory / "samples.jsonl.gz", "wt") as stream:
            for sequence, (clients, batch) in enumerate(CASES[order:] + CASES[:order]):
                jobs = prepare(mode, records, clients, batch, sequence, first)
                result = measure_case(node, mode, latest, sequence, clients, batch, jobs, stream)
                cases.append(result)
                first += result["metrics"]["records"]
        node.stop()
        node.start()
        verify(node, latest)
        if node.call("/api/db/storage")[0]["native_disk"].get("writer_failed") is not False:
            raise ValueError("The native writer is unhealthy")
    finally:
        node.close()
    return {"mode": mode, "round": round_index, "cases": cases, "directory": directory.name,
            "verified_keys": len(latest)}


def report(manifest):
    lines = [f'# Write paths on {manifest["records"]:,} seed records',
             f'Candidate `{manifest["revision"]}` • six rounds in balanced order',
             "", "Inserts grow the home. Both updates reuse the same 256 keys.",
             "Median p95 per logical request, in milliseconds. The read column is the median "
             "of round means for time in read exchanges. The difference is the median paired p95 change.",
             "", "| Clients | Records per write | Insert | Known revision | Read first | Read RPCs (ms) | Read first minus known (ms) |",
             "|---:|---:|---:|---:|---:|---:|---:|"]
    for clients, batch in CASES:
        rows = {mode: [c["metrics"] for h in manifest["homes"] if h["mode"] == mode
                       for c in h["cases"] if (c["clients"], c["batch"]) == (clients, batch)]
                for mode in MODES}
        if any(len(v) != 6 for v in rows.values()):
            raise ValueError("Missing write path or round")
        elapsed = [median(m["p95_ms"] for m in rows[k]) for k in MODES]
        direct = median(m["mean_read_ms"] for m in rows["refresh"])
        change = median(b["p95_ms"] - a["p95_ms"] for a, b in zip(rows["known"], rows["refresh"]))
        values = " | ".join(f"{v:.3f}" for v in elapsed)
        lines.append(f"| {clients} | {batch} | {values} | {direct:.3f} | {change:+.3f} |")
    return "\n".join(lines) + "\n"


def main(lane):
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise ValueError("Write paths require a hosted GitHub Actions runner")
    revision, driver = os.environ["CANDIDATE_SHA"], os.environ["DRIVER_SHA"]
    if any(not re.fullmatch("[0-9a-f]{40}", value) for value in (revision, driver)):
        raise ValueError("Expected full source revisions")
    output = Path(os.environ["BENCH_OUTPUT"]).resolve(strict=True)
    if output.parent != Path(os.environ["RUNNER_TEMP"]).resolve(strict=True):
        raise ValueError("Use the external runner result directory")
    binary = Path(os.environ["BENCH_BINARY_ROOT"]) / revision / "lastdbd"
    records = SIZES[lane]
    manifest = {"revision": revision, "driver": driver, "sha256": file_hash(binary),
                "records": records, "host": host_details(), "homes": [], "complete": False}
    signal.signal(signal.SIGTERM, interrupted)
    path = output / "write-paths.json"
    save(path, manifest)
    for index, order in enumerate(itertools.permutations(MODES)):
        for mode in order:
            print(f"Round {index + 1} of 6, {mode} on {records:,} seed records", flush=True)
            manifest["homes"].append(measure_home(output, binary, revision, records, index, mode))
            save(path, manifest)
    publish_summary(output, report(manifest))
    manifest["complete"] = True
    save(path, manifest)


if __name__ == "__main__":
    main(sys.argv[1])
