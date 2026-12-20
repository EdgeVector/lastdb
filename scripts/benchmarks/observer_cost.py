"""One manual CI comparison of trace overhead using the existing mixed workload."""

from collections import Counter
from pathlib import Path
from statistics import median
import os

from node import Node, file_hash, publish_summary, save
from workload import SCHEMA, Workload, read_request, read_rows, validate_read

# Each build and clock setting occupies every position and precedes every other
# setting equally often. The same runner hosts all cells of a block.
CELLS = (("baseline", False), ("candidate", False), ("baseline", True), ("candidate", True))
ORDERS = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))
CLIENTS = ("single", "spread", "joined", "double")


class ObservedNode(Node):
    """Keep Python clocks, request IDs and pressure sampling on for both server settings."""

    def daemon_env(self, home=None):
        env = super().daemon_env(home)
        if not self.trace:
            env.pop("LASTDB_COMMIT_TIMING", None)
        return env


def workload(work, block):
    work.seed()
    hot = list(range(work.recipe["records"] - 256, work.recipe["records"]))
    for start in range(0, len(hot), 64):
        numbers = hot[start:start + 64]
        reply = work.node.call("/app/read", read_request(numbers))[0]
        validate_read(reply, numbers)
        work.known.remember(SCHEMA, read_rows(reply))
    for count in (4, 16):
        work.measure(f"short-{count}", "mixed", clients=count, samples=256)
    for index in ORDERS[block % 4]:
        mode = CLIENTS[index]
        work.node.joined = mode in ("joined", "double")
        for count in ((4, 16) if block < 4 else (16, 4)):
            work.measure(f"{mode}-{count}", "mixed", clients=count, samples=1024,
                         processes=mode in ("spread", "double"))
    work.node.joined = False
    work.verify_updates(hot)


def measure(path, build, recipe, block, trace, verify):
    binary = Path(os.environ["BENCH_BINARY_ROOT"]) / build["revision"] / "lastdbd"
    if file_hash(binary) != build["sha256"] or build["workers"]:
        raise ValueError("Require the two original verified programs and default workers")
    path.mkdir()
    node = ObservedNode(binary, build["revision"], path, record_protocol=True,
                        environment={"LASTDB_COMMIT_TIMING": "1", "LASTDBD_STDIO_LOG_ROTATION": "0"})
    node.trace = trace
    try:
        node.start()
        work = Workload(node, recipe, path)
        try:
            workload(work, block)
        finally:
            work.raw.close()
    finally:
        node.close()
    hashes = verify(path)
    with (path / "node.log").open("rb") as log:
        totals = Counter(line.split()[0].decode() for line in log
                         if line.startswith((b"mixed_clock ", b"write_clock ", b"lastdb_commit ")))
    if bool(totals["lastdb_commit"]) != trace:
        raise ValueError("Unexpected commit clock setting")
    for case, metric in work.metrics.items():
        if "phase_coverage" in metric and not metric["phase_coverage"]["complete"]:
            raise ValueError(f"Incomplete measured writes for {case}")
    return hashes, totals, work.metrics


def compare(output, main, verify):
    controls = {"binaries": main["binaries"], "driver": main["driver_revision"], "host": main["host"],
                "blocks": [], "complete": False}
    for block in range(8):
        order = ORDERS[block % 4]
        pair = []
        for i in (order if block < 4 else order[::-1]):
            label, trace = CELLS[i]
            path = output / f"observed-{block}-{i}"
            hashes, counters, metrics = measure(path, main["binaries"][label], main["recipe"], block, trace, verify)
            pair.append(dict(directory=path.name, label=label, trace=trace, counts=counters, hashes=hashes,
                             p95={name: metric["p95_ms"] for name, metric in metrics.items()}))
        if len({row["hashes"] for row in pair}) != 1:
            raise ValueError("Different requests or recovered records in matched comparisons")
        controls["blocks"].append(pair)
        save(output / "observer.json", controls)
    controls["complete"] = True
    save(output / "observer.json", controls)
    lines = ["## Observer cost on one runner", "",
             "Eight balanced blocks, generated homes, identical driver clocks. Median p95 in ms.",
             "Spread uses four interpreters. Joined sends the small request at once. Double uses both.",
             "", "| Traffic | Before off | After off | Before on | After on |", "|---|---:|---:|---:|---:|"]
    for name in controls["blocks"][0][0]["p95"]:
        values = [median(row["p95"][name] for group in controls["blocks"] for row in group
                         if (row["label"], row["trace"]) == cell) for cell in CELLS]
        lines.append(f"| {name} | " + " | ".join(f"{v:.3f}" for v in values) + " |")
    publish_summary(output, "\n".join(lines) + "\n", "observer.md")
