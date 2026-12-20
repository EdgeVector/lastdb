"""Run the same mixed clients in four fresh interpreters on one CI socket."""

from concurrent.futures import ThreadPoolExecutor
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import threading
import time

from node import Node, RecordProtocol
from benchmarks.commit_timing import set_id_range
from benchmarks.drafts import KnownRows, identity
from workload import SCHEMA, Workload, record_key


PROCESSES = 4


class _Client(Node):
    """Use the parent's versioned RPC adapter without creating or owning a home."""

    def __init__(self, socket, version, untagged, timing, joined):
        self.socket, self.app_api_version, self.untagged_reads = socket, version, untagged
        self.environment = {"LASTDB_COMMIT_TIMING": timing}
        self.record_protocol = RecordProtocol()
        self.joined = joined


class _Group(Workload):
    """Only the parent owns the result stream and the restart readback."""

    def __init__(self, endpoint, case, recipe, records):
        self.node = _Client(*endpoint)
        self.case, self.recipe, self.pace = case, recipe, 0
        self.known = None
        if records is not None:
            self.known = KnownRows(len(records))
            self.known.remember(SCHEMA, records)


def _partitions(jobs):
    """Each updated key belongs to a single serial client, even when the hot set wraps."""
    owners = {}
    for client, items in enumerate(jobs):
        for kind, numbers, _, _ in items:
            if len(numbers) != 1:
                raise ValueError("Process comparison requires single-record operations")
            if kind == "write" and owners.setdefault(numbers[0], client) != client:
                raise ValueError("A key has more than one writer in the process comparison")
    return [[n for n, client in owners.items() if client // (len(jobs) // PROCESSES) == i] for i in range(PROCESSES)]


def _records(known, numbers):
    if known is None:
        return None
    rows = known.snapshot({n: identity(None, SCHEMA, record_key(n)) for n in numbers})
    if any(value is None for value in rows.values()):
        raise ValueError("Missing acknowledged row for a process-owned key")
    return [{"key": record_key(n), "revision": revision, "record": record}
            for n, (revision, record) in rows.items()]


def _run_group(index, endpoint, case, recipe, jobs, numbers, records, gate, result):
    first = 1_000_000_001 + index * 1_000_000
    set_id_range(first, first + 1_000_000)
    group = _Group(endpoint, case, recipe, records)

    def ready():
        # The last local thread announces readiness, then waits for the timed start.
        gate.wait(timeout=60)
        gate.wait(timeout=30)

    barrier = threading.Barrier(len(jobs), action=ready)
    stopped = threading.Event()
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futures = [pool.submit(group.worker, items, barrier, stopped, "mixed", client)
                   for client, items in enumerate(jobs, start=index * len(jobs))]
        rows = [sample for future in futures for sample in future.result()]
        gate.wait(timeout=180)
    # Result transfer and snapshot reconciliation happen after all four groups finish.
    for row in rows:
        row["client_process"] = index
    result.write_text(json.dumps({"samples": rows, "records": _records(group.known, numbers),
                                  "totals": group.node.record_protocol.status()["totals"]}))


def _collect(work, children, batches, partitions):
    deadline = time.monotonic() + 30
    rows = []
    for (child, result), jobs, numbers in zip(children, batches, partitions, strict=True):
        child.join(timeout=max(0, deadline - time.monotonic()))
        if child.exitcode != 0:
            raise RuntimeError(f"Benchmark client did not exit cleanly: {child.exitcode}")
        data = json.loads(result.read_bytes())
        samples = data["samples"]
        if [r["request_id"] for r in samples] != [item[3] for items in jobs for item in items]:
            raise ValueError("Incomplete client process results")
        if work.known is not None:
            if [r["key"] for r in data["records"]] != [record_key(n) for n in numbers]:
                raise ValueError("Client returned the wrong acknowledged keys")
            work.known.remember(SCHEMA, data["records"])
        with work.node.record_protocol.lock:
            work.node.record_protocol.totals.update(data["totals"])
        rows.extend(samples)
    return rows


def _stop(children):
    for child, _ in children:
        if child.is_alive():
            child.terminate()
    for child, _ in children:
        if child.pid is not None:
            child.join(timeout=2)
            if child.is_alive():
                child.kill()
                child.join(timeout=5)
        child.close()


def run_processes(work, jobs, mode):
    """Measure saturated traffic. Keep process startup and result collection outside the clock."""
    if mode != "mixed" or len(jobs) not in (4, 16, 32) or work.pace:
        raise ValueError("The process comparison requires 4, 16 or 32 unpaced mixed clients")
    node = work.node
    if (os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or node.owner["pid"] != os.getpid() or not node.owner["generated_data_only"]):
        raise ValueError("Use the generated home on its hosted runner")
    endpoint = (node.socket, node.app_api_version, node.untagged_reads,
                node.environment.get("LASTDB_COMMIT_TIMING"), getattr(node, "joined", False))
    partitions = _partitions(jobs)
    count = len(jobs) // PROCESSES
    batches = [jobs[i:i + count] for i in range(0, len(jobs), count)]
    context = multiprocessing.get_context("spawn")
    gate = context.Barrier(PROCESSES + 1)
    children = []
    with tempfile.TemporaryDirectory(prefix="mixed-clients-", dir=os.environ["RUNNER_TEMP"]) as tmp:
        try:
            for i, (items, numbers) in enumerate(zip(batches, partitions, strict=True)):
                result = Path(tmp) / f"{i}.json"
                args = (i, endpoint, work.case, work.recipe, items, numbers,
                        _records(work.known, numbers), gate, result)
                child = context.Process(target=_run_group, args=args, daemon=True)
                children.append((child, result))
                child.start()
            gate.wait(timeout=60)
            started_us = time.time_ns() // 1000
            start = time.perf_counter()
            gate.wait(timeout=30)
            gate.wait(timeout=180)
            elapsed = time.perf_counter() - start
            ended_us = time.time_ns() // 1000
            return _collect(work, children, batches, partitions), elapsed, started_us, ended_us
        finally:
            _stop(children)
