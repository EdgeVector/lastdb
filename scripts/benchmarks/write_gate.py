#!/usr/bin/env python3
"""Compare 16 durable writers on paired CI programs and publish the writer report."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib, json, os, re, signal, sys, threading, time
from pathlib import Path
from statistics import median

from commit_timing import capture_timing
from node import Node, file_hash, publish_summary, save
from benchmarks.drafts import KnownRows
from phases import capture_phases, log_lines, read_snapshot
from process_counters import counter_delta, read_counters
from run import host_details, interrupted
from writer_volume import compare_volumes, volume_summary
from workload import FIELDS, HASH, SCHEMA, Workload, describe, encoded, fields, key, read_rows, seed_schema
import v1_records as v1

RECORDS = 100000


class Writers:
    def __init__(self, node):
        self.node = node
        self.versions = {}
        self.known = KnownRows(256)
        self.sequence = 0

    @staticmethod
    def mutation(number, version, create=False):
        """A create, or a replace draft of title and body that the benchmark client fills with the revision."""
        value = fields(number, version)
        if create:
            return v1.create_item(SCHEMA, {"hash": HASH, "range": key(number)}, value)
        return v1.replace_item(SCHEMA, {"hash": HASH, "range": key(number)}, {n: value[n] for n in ("title", "body")})

    def seed(self):
        seed_schema(self.node)
        actual = self.node.call(f"/api/schema/{SCHEMA}")[0]["schema"]
        if len(set(actual["field_hashes"].values())) != len(FIELDS):
            raise ValueError("Benchmark schema must have distinct canonical fields")
        save(self.node.output / "schema-identities.json", {SCHEMA: actual})
        for first in range(0, RECORDS, 128):
            numbers = range(first, min(first + 128, RECORDS))
            response, _, _ = self.node.call("/app/write", v1.contract.write_request(
                [self.mutation(n, "seed", True) for n in numbers]))
            Workload.validate_write(response, len(numbers))
        if self.node.call("/api/db/flush", method="POST")[0].get("durable") is not True:
            raise ValueError("Generated seed lacks its durable flush")
        self.node.stop()
        self.node.start()
        self.verify()

    def verify(self):
        numbers = [*range(32), *range(RECORDS - 256, RECORDS)]
        for first in range(0, len(numbers), 64):
            selected = numbers[first:first + 64]
            result = self.node.call("/app/read", v1.contract.read_request(
                [v1.point(SCHEMA, {"hash": HASH, "range": key(n)}) for n in selected]))[0]
            rows = read_rows(result)
            expected = {(HASH, key(n)): fields(n, self.versions.get(n, "seed")) for n in selected}
            actual = {(r["key"]["hash"], r["key"]["range"]): r["record"] for r in rows}
            if len(rows) != len(selected) or actual != expected:
                raise ValueError("A known-key read differs from the last durable write")
            self.known.remember(SCHEMA, [r for r in rows if r["key"]["range"] >= key(RECORDS - 256)])

    def jobs(self, name, clients, batch, requests):
        jobs = [[] for _ in range(clients)]
        owners = [{RECORDS - 256 + client + clients * n for n in range(256 // clients)} for client in range(clients)]
        if sum(map(len, owners)) != len(set.union(*owners)):
            raise ValueError("Writers unexpectedly share keys")
        for index in range(requests):
            client, turn = index % clients, index // clients
            owned = sorted(owners[client])
            numbers = [owned[(turn * batch + n) % len(owned)] for n in range(batch)]
            version = f"{name}-{index}"
            body = encoded({"mutations": [self.mutation(n, version) for n in numbers]})
            jobs[client].append((body, f"wc-{name}-{index:06d}", numbers))
            self.versions.update({n: version for n in numbers})
        return jobs

    def measure(self, name, clients, batch=1, requests=2048):
        jobs = self.jobs(name, clients, batch, requests)
        barrier = threading.Barrier(clients + 1)

        def worker(client):
            rows = []
            barrier.wait(timeout=30)
            for body, request_id, numbers in jobs[client]:
                transport = {}
                result, elapsed, _ = self.node.call(
                    "/app/write", body, request_id=request_id, transport=transport, known_rows=self.known)
                Workload.validate_write(result, len(numbers))
                rows.append({"case": name, "kind": "write", "client": client, "records": len(numbers),
                             "request_id": request_id, "request_sha256": hashlib.sha256(body).hexdigest(),
                             "elapsed_ms": elapsed, "resident_stages_us": result.get("resident_stages_us"), **transport})
            return rows

        status = self.node.call("/api/status")[0]["status"]
        snapshot = read_snapshot(self.node, status)
        with ThreadPoolExecutor(max_workers=clients) as pool:
            futures = [pool.submit(worker, client) for client in range(clients)]
            before = {"daemon": read_counters(self.node.process.pid), "client": read_counters(os.getpid())}
            started_us, started = time.time_ns() // 1000, time.monotonic_ns()
            barrier.wait(timeout=30)
            rows = [row for future in futures for row in future.result()]
            ended, ended_us = time.monotonic_ns(), time.time_ns() // 1000
            after = {"daemon": read_counters(self.node.process.pid), "client": read_counters(os.getpid())}
        if len(rows) != requests:
            raise ValueError("The write case did not complete all requests")
        result = {"name": name, "clients": clients, "batch_records": batch, "requests": requests,
                  "maximum_inflight_records": clients * batch,
                  "workers": status["uds"]["workers"], "native_timing": self.node.native_timing,
                  "stdio_log_rotation": self.node.environment["LASTDBD_STDIO_LOG_ROTATION"],
                  "case_started_unix_us": started_us, "case_ended_unix_us": ended_us,
                  "wall_ns": ended - started, "metrics": describe(rows, (ended - started) / 1e9),
                  "process": {label: counter_delta(before[label], after[label]) for label in before}}
        for label, observation in result["process"].items():
            cpu = observation["derived"]["process_cpu_ns"]
            if cpu is None or not observation["process_identity_same"]:
                raise ValueError(f"Missing stable {label} CPU observations")
            observation["average_cpu_cores"] = cpu / observation["elapsed_ns"]
        coverage = capture_phases(self.node, self.node.output, name, self.sequence, rows, snapshot)
        result["phase_coverage"] = coverage
        result["write_phases"] = coverage.get("write_phases")
        self.sequence += 1
        save(self.node.output / f"{name}-samples.json", rows)
        self.verify()
        save(self.node.output / f"{name}.json", result)
        print(json.dumps({"case": name, "metrics": result["metrics"]}), flush=True)
        return result


def diagnostics(directory, cases):
    path = directory / "node.log"
    if path.stat().st_size > 256 * 2**20:
        raise ValueError("The investigation log exceeds its 256 MiB bound")
    for case in cases:
        wp = case.get("write_phases")
        if wp is not None and wp["writes"] != case["requests"]:
            raise ValueError("Committed /api/ops write_phases count differs from measured write calls")


def _phase_mean_ms(case, name):
    wp = case.get("write_phases")
    if not wp:
        return None
    for row in wp.get("phases") or []:
        if row["phase"] == name:
            return row["mean_ns"] / 1e6
    return None


def measure_home(args, label, pair, *, temporary_directory=None):
    revision, binary = getattr(args, f"{label}_revision"), getattr(args, label)
    directory = args.output / f"pair-{pair}-{label}"
    directory.mkdir()
    node = Node(binary, revision, directory, temporary_directory=temporary_directory,
                environment={"LASTDBD_STDIO_LOG_ROTATION": "1"}, record_protocol=True)
    home = {"label": label, "pair": pair, "revision": revision,
            "directory": directory.name, "complete": False, "cases": []}
    try:
        node.start()
        writes = Writers(node)
        writes.seed()
        home["cases"].append(writes.measure("ordinary-16", 16))
        if pair == 2:
            node.stop()
            node.native_timing = True
            node.environment.update(LASTDB_COMMIT_TIMING="1", LASTDBD_STDIO_LOG_ROTATION="0")
            node.start()
            writes.verify()
            home["cases"].append(writes.measure("native-16", 16))
        if node.call("/api/db/storage")[0]["native_disk"].get("writer_failed") is not False:
            raise ValueError("The native writer is unhealthy")
    finally:
        node.close()
    diagnostics(directory, home["cases"])
    if pair == 2:
        capture_timing(directory, [case for case in home["cases"] if case["native_timing"]])
    home["complete"] = True
    return home


def render_report(output):
    data = json.loads((output / "write-gate.json").read_text())
    if not data["complete"] or len(data["homes"]) != 6 or not all(h["complete"] for h in data["homes"]):
        raise ValueError(f"Incomplete writer comparison: {data.get('error', 'missing homes')}")
    lines = ["# Paired 16-writer comparison", "",
             f"Driver: `{data['driver_revision']}`. Each fresh home has {data['records']} generated records.",
             "Six fresh homes form three alternating base/candidate pairs on this runner.",
             "Every client owns different keys in one schema and one hash.",
             "Each case completes 2,048 durable single-record updates with known revisions and verifies the final values.",
             "Per-request phase means use aggregate changes in `/api/ops`. Dotted sub-phases overlap their parent.", "",
             "| Home / case | P95 ms | Records/s | Daemon CPU cores | Prepare mean ms | Request commit mean ms | Handler mean ms |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    ordinary, detail, cases = {label: [] for label in ("baseline", "candidate")}, [], []
    for home in data["homes"]:
        cleanup = json.loads((output / home["directory"] / "cleanup.json").read_text())
        if not cleanup["daemon_stopped"] or not cleanup["removed"]:
            raise ValueError("A generated writer home lacks complete cleanup")
        for case in home["cases"]:
            metrics = case["metrics"]
            cases.append((f"{home['directory']} / {case['name']}", case["phase_coverage"]))
            if case["name"] == "ordinary-16":
                ordinary[home["label"]].append(metrics)
            fmt = lambda name: f"{val:.3f}" if (val := _phase_mean_ms(case, name)) is not None else "unreported"
            lines.append(f"| {home['directory']} / {case['name']} | {metrics['p95_ms']:.3f} | "
                         f"{metrics['records_per_second']:.2f} | {case['process']['daemon']['average_cpu_cores']:.3f} | "
                         f"{fmt('prepare')} | {fmt('commit')} | {fmt('handler')} |")
            if case["name"] == "native-16" and case.get("write_phases"):
                detail.extend(["", f"## {home['directory']} `/api/ops` write_phases", "", "```json",
                               json.dumps(case["write_phases"], indent=2, sort_keys=True), "```"])
    if any(len(values) != 3 for values in ordinary.values()):
        raise ValueError("Ordinary measurements lack three complete pairs")
    lines.extend(["", "| Ordinary median of three cases | Base | Candidate | Change |", "|---|---:|---:|---:|"])
    for field in ("p95_ms", "records_per_second"):
        base, cand = (median(row[field] for row in ordinary[label]) for label in ("baseline", "candidate"))
        lines.append(f"| {field} | {base:.3f} | {cand:.3f} | {(cand / base - 1) * 100:+.1f}% |")
    lines.extend(["", "Speed changes remain advisory. Completion and verified uploads remain required.",
                  "Fresh homes and the focused history do not replay the full nightly workload."])
    return "\n".join(lines + log_lines(cases) + volume_summary(output) + detail) + "\n"


def main():
    if sys.argv[1:2] == ["report"]:
        parser = argparse.ArgumentParser(prog="write_gate.py report", description=__doc__)
        parser.add_argument("--output", type=Path, required=True)
        args = parser.parse_args(sys.argv[2:])
        try:
            report, code = render_report(args.output), 0
        except (OSError, ValueError, KeyError, TypeError) as error:
            report, code = f"# Paired writer comparison incomplete\n\n{type(error).__name__}: {error}\n", 1
        publish_summary(args.output, report)
        return code
    parser = argparse.ArgumentParser(description=__doc__)
    for label in ("baseline", "candidate"):
        parser.add_argument(f"--{label}", type=Path, required=True)
        parser.add_argument(f"--{label}-revision", required=True)
    parser.add_argument("--driver-revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        parser.error("Writer comparisons require a GitHub-hosted Actions runner")
    if any(not re.fullmatch(r"[0-9a-f]{40}", r) for r in (args.baseline_revision, args.candidate_revision, args.driver_revision)):
        parser.error("Every source revision must be a complete SHA")
    parent = Path(os.environ["BENCH_OUTPUT"]).resolve(strict=True)
    if args.output.exists() or args.output.is_symlink() or args.output.parent.resolve() != parent:
        parser.error("The comparison requires a fresh child of the external CI result directory")
    if parent.parent != Path(os.environ["RUNNER_TEMP"]).resolve(strict=True):
        parser.error("The result directory must be outside Git in RUNNER_TEMP")
    args.output.mkdir()
    programs = {label: {"revision": getattr(args, f"{label}_revision"), "sha256": file_hash(getattr(args, label))}
                for label in ("baseline", "candidate")}
    manifest = {"complete": False, "driver_revision": args.driver_revision, "host": host_details(), "records": RECORDS,
                "pairs": 3, "requests_per_case": 2048, "clients": 16, "batch_records": 1, "schema": "GitHubBenchmark",
                "hash": "generated", "programs": programs, "homes": [],
                "scope": "Three alternating pairs; separate final-pair native capture"}
    signal.signal(signal.SIGTERM, interrupted)
    try:
        for pair in range(3):
            for label in (("baseline", "candidate") if pair % 2 == 0 else ("candidate", "baseline")):
                print(json.dumps({"pair": pair, "version": label}), flush=True)
                manifest["homes"].append(measure_home(args, label, pair))
                save(args.output / "write-gate.json", manifest)
        if os.environ.get("BENCH_INVESTIGATION") == "true":
            compare_volumes(args, programs["candidate"], measure_home)
        manifest["complete"] = True
    except BaseException as error:
        manifest["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        save(args.output / "write-gate.json", manifest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
