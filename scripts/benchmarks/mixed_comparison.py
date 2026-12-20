#!/usr/bin/env python3
"""Compare two verified programs with a fixed input rate and three saturated client modes."""

import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import signal
from statistics import median

from node import Node, file_hash, publish_summary, save
from mixed_timing import capture_mixed
from run import host_details, interrupted
from workload import PROFILES, SCHEMA, Workload, read_request, read_rows, validate_read

MODES = ("steady", "paced", "process", "joined")
SIDES = ("baseline", "candidate")
COUNT = 2048
RATE = 800


def exercise(work, pair):
    work.seed()
    hot = list(range(work.recipe["records"] - 256, work.recipe["records"]))
    for start in range(0, len(hot), 64):
        numbers = hot[start:start + 64]
        reply = work.node.call("/app/read", read_request(numbers))[0]
        validate_read(reply, numbers)
        work.known.remember(SCHEMA, read_rows(reply))
    # Rotate which workload runs on the freshly warmed state, identically on both builds.
    for mode in MODES[pair:] + MODES[:pair]:
        work.pace = RATE if mode == "paced" else 0
        work.node.joined = mode == "joined"
        work.measure(mode, "mixed", clients=32, samples=COUNT, processes=mode == "process")
        if work.metrics[mode]["phase_coverage"]["observed_writes"] is not None:
            if not work.metrics[mode]["phase_coverage"]["complete"]:
                raise ValueError("Mixed write coverage differs from the issued workload")
        work.node.joined = False
    work.verify_updates(hot)


def verify(path):
    digest = hashlib.sha256()
    with gzip.open(path / "samples.jsonl.gz", "rt") as stream:
        for line in stream:
            row = json.loads(line)
            rpc, = row["physical_requests"]
            if (row["retries"] or rpc["response_status"] != 200
                    or rpc["path"] != "/app/" + row["kind"]):
                raise ValueError("Unexpected mixed call sequence")
            digest.update(json.dumps([row[k] for k in ("case", "client", "client_request", "kind",
                                                       "request_sha256")]).encode())
    readback = json.loads((path / "readback.json").read_text())
    if readback["records"] != 256 or not readback["verified_revisions"]:
        raise ValueError("Incomplete post-restart readback")
    return digest.hexdigest(), readback["sha256"]


def measure(path, revision, binary, workers, pair, recipe):
    path.mkdir()
    node = Node(binary, revision, path, workers=workers, record_protocol=True,
                environment={"LASTDB_COMMIT_TIMING": "1", "LASTDBD_STDIO_LOG_ROTATION": "0"})
    try:
        node.start()
        work = Workload(node, recipe, path)
        try:
            exercise(work, pair)
        finally:
            work.raw.close()
    finally:
        node.close()
    summary = capture_mixed(path)
    if set(summary) != set(MODES):
        raise ValueError("Missing mixed comparison case")
    requests, content = verify(path)
    return {"requests_sha256": requests, "content_sha256": content,
            "measurements": {mode: {"rate": work.metrics[mode]["requests_per_second"],
                                    "late_p95_ms": work.metrics[mode].get("late_p95_ms"),
                                    "missed_slots": work.metrics[mode].get("missed_slots"),
                                    **summary[mode]} for mode in MODES}}


def report(output, data):
    lines = ["# Mixed traffic on 32 clients", "",
             "Four alternating pairs. Median round p95 in ms and completed logical requests per second. "
             "Each case has 1,024 reads and 1,024 conditional writes. Paced traffic targets 800/s. "
             "Steady uses one Python process. Process uses four. Joined sends headers and body together.", "",
             "| Mode | Read before | Read after | Write before | Write after | Rate before | Rate after |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for mode in MODES:
        values = []
        for field in ("read", "write", "rate"):
            for side in SIDES:
                records = [r["measurements"][mode][field] for r in data["runs"] if r["label"] == side]
                value = median(records if field == "rate" else (r["p95_ms"] for r in records))
                values.append(f"{value:.3f}")
        lines.append(f"| {mode} | " + " | ".join(values) + " |")
    lines += ["", "The paced clock includes a 20 ms launch lead. Latency excludes the intended delay. "
              "Each missed slot means the request started at least 40 ms late.", "",
              "| Round | Build | Mixed calls timed | Linked writes | Paced p95 lateness (ms) | Missed slots |",
              "|---|---|---:|---:|---:|---:|"]
    for run in data["runs"]:
        m = run["measurements"]
        timed = sum(v["timed"] for v in m.values())
        linked = [v["linked_writes"] for v in m.values()]
        covered = str(sum(linked)) if None not in linked else "unavailable"
        lines.append(f"| {run['pair'] + 1} | {run['label']} | {timed}/{COUNT * len(MODES)} | "
                     f"{covered} | {m['paced']['late_p95_ms']:.3f} | {m['paced']['missed_slots']} |")
    publish_summary(output, "\n".join(lines) + "\n")


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise ValueError("Use a GitHub-hosted runner")
    output = Path(os.environ["BENCH_OUTPUT"]).resolve(strict=True)
    if output.parent != Path(os.environ["RUNNER_TEMP"]).resolve(strict=True):
        raise ValueError("Use the runner temporary directory")
    profile = os.environ["BENCH_PROFILE"]
    if profile not in ("standard", "nightly"):
        raise ValueError("Use the standard or nightly speed profile")
    signal.signal(signal.SIGTERM, interrupted)
    recipe = dict(PROFILES[profile], pairs=4, native_timing=False, reuse_rows=True, mixed_samples=COUNT,
                  paced_rps=RATE, clients=32, modes=MODES)
    data = {"profile": profile, "recipe": recipe, "runs": [], "host": host_details(),
            "driver_revision": os.environ["DRIVER_SHA"], "complete": False, "binaries": {}}
    for pair in range(4):
        match = set()
        for label in (SIDES if pair % 2 == 0 else SIDES[::-1]):
            revision = os.environ[label.upper() + "_SHA"]
            if not re.fullmatch("[0-9a-f]{40}", revision):
                raise ValueError("Invalid program revision")
            binary = Path(os.environ["BENCH_BINARY_ROOT"]) / revision / "lastdbd"
            workers = int(os.environ["BENCH_" + label.upper() + "_WORKERS"])
            data["binaries"][label] = {"revision": revision, "sha256": file_hash(binary), "workers": workers}
            path = output / f"pair-{pair}-{label}"
            result = measure(path, revision, binary, workers, pair, recipe)
            match.add((result["requests_sha256"], result["content_sha256"]))
            data["runs"].append(dict(result, directory=path.name, pair=pair, label=label))
            save(output / "mixed.json", data)
        if len(match) != 1:
            raise ValueError("Mixed requests or recovered records differ within a pair")
    data["complete"] = True
    save(output / "mixed.json", data)
    report(output, data)
    if (os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch" and profile == "standard"
            and os.environ.get("BENCH_INVESTIGATION") == "true"):
        from observer_cost import compare
        compare(output, data, verify)


if __name__ == "__main__":
    main()
