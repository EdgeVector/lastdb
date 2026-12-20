"""Temporary timing on the same generated homes, RPCs and alternating clients as speed CI."""
import sys

from benchmarks.commit_timing import capture_timing
from node import Node, save
from workload import SCHEMA, Workload, read_request, read_rows, validate_read


def collect(path, metrics):
    capture_timing(path, [dict(m, name=k) for k, m in metrics.items() if "phase_coverage" in m])
    rows = {}
    with (path / "node.log").open(errors="replace") as log:
        for line in log:
            if line.startswith("mixed_clock "):
                identifier, *ticks = map(int, line.split()[1:])
                if len(ticks) != 6 or identifier in rows:
                    raise ValueError("Ambiguous read timing")
                rows[identifier] = ticks
    if not rows:
        raise ValueError("Missing read timing")
    save(path / "reads.json", {"stages": ["accepted", "worker", "reserved", "parsed", "routed", "finished"],
                               "unit": "unix_us", "rows": rows})


def timed_cases(work, pair):
    work.seed()
    hot = list(range(work.recipe["records"] - 256, work.recipe["records"]))
    for start in range(0, len(hot), 64):
        numbers = hot[start:start + 64]
        result = work.node.call("/app/read", read_request(numbers))[0]
        validate_read(result, numbers)
        if work.known is not None:
            work.known.remember(SCHEMA, read_rows(result))
    cases = [("short", 4, 256, 0), ("short", 16, 256, 0), ("short", 32, 256, 0),
             ("long", 32, 2048, 0), ("paced", 32, 2048, 800), ("switch", 32, 2048, 0)]
    offset = (pair * 2) % len(cases)
    previous = sys.getswitchinterval()
    save(work.output / "settings.json", {"original_seconds": previous, "switch_seconds": 0.0005,
                                         "paced_requests_per_second": 800})
    for label, clients, count, rate in cases[offset:] + cases[:offset]:
        work.pace = rate
        try:
            if label == "switch":
                sys.setswitchinterval(0.0005)
            work.measure(f"{label}/{clients}", "mixed", clients=clients, samples=count)
        finally:
            sys.setswitchinterval(previous)
    work.verify_updates(hot)


def clocks(output, binary, revision, recipe):
    for pair in range(4):
        for reuse in ([False, True] if pair % 2 == 0 else [True, False]):
            path = output / f"clocks-{pair}-{'candidate' if reuse else 'baseline'}"
            path.mkdir()
            node = Node(binary, revision, path, record_protocol=True,
                        environment={"LASTDB_COMMIT_TIMING": "1", "LASTDBD_STDIO_LOG_ROTATION": "0"})
            try:
                node.start()
                work = Workload(node, dict(recipe, reuse_rows=reuse), path)
                try:
                    timed_cases(work, pair)
                finally:
                    work.raw.close()
            finally:
                node.close()
            collect(path, work.metrics)
