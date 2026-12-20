"""Measure default-store log flushes, request phase deltas and update tails."""

from __future__ import annotations

import gzip
import json

from node import save

REPORTED_WRITE_CASES = (
    "insert/1", "insert/128", "update/1", "update/128",
    "concurrent-write/1", "concurrent-write/4", "concurrent-write/16",
    "concurrent-write/32", "concurrent-mixed/32",
)


def optional_reply(node, path):
    try:
        return node.call(path)[0]
    except RuntimeError as error:
        if getattr(error, "status", None) != 404:
            raise
        return None


def read_snapshot(node, status=None):
    """Only retain the default database's log counters from the owner status."""
    if status is None:
        reply = optional_reply(node, "/api/status")
        status = reply["status"] if reply is not None else {}
    ops = optional_reply(node, "/api/ops")
    return {"ops": ops, "commit_log": status.get("commit_log"), "start_ms": status.get("process_start_ms")}


def log_delta(before, after, writes):
    """The store counts a shared append just once. Its maximum is cumulative."""
    a, b = before["commit_log"], after["commit_log"]
    if any(not s or s.get("flushes") is None or s.get("total_flush_micros") is None for s in (a, b)):
        return None
    flushes = b["flushes"] - a["flushes"]
    micros = b["total_flush_micros"] - a["total_flush_micros"]
    if flushes < 0 or micros < 0:
        raise ValueError("Commit log counters went backwards during a case")
    return {"flushes": flushes, "total_flush_micros": micros,
            "mean_flush_micros": micros / flushes if flushes else None,
            "requests_per_flush": writes / flushes if writes and flushes else None}


def phase_delta(before, after):
    if before is None or after is None:
        return None
    before_wp, after_wp = before.get("write_phases"), after.get("write_phases")
    if before_wp is None or after_wp is None:
        return None
    before_totals = {row["phase"]: row["total_ns"] for row in before_wp["phases"]}
    writes = after_wp["writes"] - before_wp["writes"]
    if writes < 0:
        raise ValueError("Committed write count went backwards during a case")
    phases = []
    for row in after_wp["phases"]:
        name = row["phase"]
        if name not in before_totals:
            continue
        total_ns = row["total_ns"] - before_totals[name]
        if total_ns < 0:
            raise ValueError(f"Write phase {name} went backwards during a case")
        phases.append({
            "phase": name,
            "total_ns": total_ns,
            "mean_ns": total_ns / writes if writes else None,
            "daemon_slowest_ns": row.get("slowest_ns"),
        })
    return {"writes": writes, "phases": phases}


def outside_handler_ns(before, after, delta):
    """Apply the difference of sums only when both clocks cover the same write count."""
    def totals(ops):
        rows = [row for row in ops["calls"] if row.get("client") == "github-benchmark"
                and row["call"].startswith("/app/") and row["call"].endswith("/write")]
        return sum(row["count"] for row in rows), sum(row["total_ns"] for row in rows)

    handler = next((p["total_ns"] for p in delta["phases"] if p["phase"] == "handler"), None)
    if handler is None or not delta["writes"]:
        return None
    n0, t0 = totals(before)
    n1, t1 = totals(after)
    if n1 - n0 != delta["writes"] or t1 - t0 < handler:
        return None
    return (t1 - t0 - handler) / delta["writes"]


def capture_phases(node, output, case, sequence, samples, before):
    after = read_snapshot(node)
    if before["start_ms"] != after["start_ms"]:
        raise ValueError(f"{case}: daemon changed during a measurement")
    delta = phase_delta(before["ops"], after["ops"])
    expected = sum(s.get("kind") == "write" and "error" not in s for s in samples)
    observed = delta["writes"] if delta is not None else None
    complete = observed == expected if observed is not None else False
    coverage = {
        "requests": len(samples),
        "write_requests": expected,
        "observed_writes": observed,
        "complete": complete,
        "write_phases": delta,
        "outside_handler_mean_ns": outside_handler_ns(before["ops"], after["ops"], delta) if complete else None,
        "commit_log": log_delta(before, after, observed if complete else None),
        "scope": "Aggregate write count coverage. The default database counts physical appends. "
                 "Request phases share commit time. daemon_slowest_ns is cumulative since startup.",
    }
    destination = output / "request-phases"
    destination.mkdir(exist_ok=True)
    save(destination / f"{sequence:02d}.json", {"case": case, "coverage": coverage, "ops": after["ops"],
         "commit_log_before": before["commit_log"], "commit_log_after": after["commit_log"]})
    return coverage


def tail_calls(samples):
    rows = []
    for sample in sorted(samples, key=lambda row: row["elapsed_ms"], reverse=True)[:5]:
        before, after = sample.get("process_before", {}), sample.get("process_after", {})
        rows.append({
            "request_id": sample["request_id"],
            "rpc_ms": sample["elapsed_ms"],
            "physical_requests": sample.get("physical_requests"),
            "resident_stages_us": sample.get("resident_stages_us"),
            "observer_before_unix_us": before.get("unix_us"),
            "observer_after_unix_us": after.get("unix_us"),
            "process_delta": sample.get("process_delta"),
        })
    return rows


def update_tail_lines(output, manifest):
    runs = []
    for run in manifest["runs"]:
        directory = output / run["directory"]
        metric_path, sample_path = directory / "metrics.json", directory / "samples.jsonl.gz"
        if not metric_path.exists() or not sample_path.exists():
            continue
        metric = json.loads(metric_path.read_text()).get("update/128")
        if metric is None:
            continue
        with gzip.open(sample_path, "rt") as source:
            samples = [row for line in source if (row := json.loads(line))["case"] == "update/128"
                       and "error" not in row]
        runs.append((run, metric, samples))
    if not runs:
        return []
    lines = ["", "## Batch-update tail diagnostics", "",
             "These are per-run percentiles and five slow requests from each run.",
             "No percentile from one measure is subtracted from another measure.",
             "Process observations bracket the logical update, including its revision reads.",
             "Process CPU and I/O counters include every daemon thread and concurrent maintenance.",
             "Missing counters have explicit reason codes. Their absence is not a measured zero.", "",
             "| Run | Calls | p50 ms | p95 ms | p99 ms | Committed /api/ops writes |", "|---|---:|---:|---:|---:|---:|"]
    for run, metric, samples in runs:
        coverage = metric.get("phase_coverage", {})
        observed = coverage.get("observed_writes")
        lines.append(f"| {run['directory']} | {len(samples)} | {metric['p50_ms']:.3f} | "
                     f"{metric['p95_ms']:.3f} | {metric['p99_ms']:.3f} | "
                     f"{observed if observed is not None else 'unreported'}/{len(samples)} |")
    for run, _, samples in runs:
        lines.extend(["", f"### {run['directory']}", "",
                      "Five slowest calls, with their own stages and counter deltas:", "", "```jsonl"])
        lines.extend(json.dumps(row, separators=(",", ":"), sort_keys=True) for row in tail_calls(samples))
        lines.append("```")
    return lines


def display(value, divisor=1):
    return f"{value / divisor:.3f}" if value is not None else "unreported"


def log_lines(cases):
    lines = ["", "## Physical log appends and request waits", "",
             "The default database counts each physical append and ordered flush once. "
             "Requests per flush is a case ratio that can include other database work.",
             "Gate wait and log phase are per-request means. A shared commit contributes time to each participant. "
             "The log phase includes more than the file write and sync.",
             "Outside handler measures the rest of the server write call when counts agree, including admission.",
             "", "| Run / case | Flushes | Append + sync mean ms | Requests / flush | Gate wait ms | Log phase ms | Outside handler ms |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for label, coverage in cases:
        log = coverage.get("commit_log") or {}
        wp = coverage.get("write_phases") or {}
        ns = {part["phase"]: part["mean_ns"] for part in wp.get("phases", [])}
        lines.append(f"| {label} | {log.get('flushes', 'unreported')} | "
                     f"{display(log.get('mean_flush_micros'), 1000)} | "
                     f"{display(log.get('requests_per_flush'))} | "
                     f"{display(ns.get('lock_wait'), 1e6)} | {display(ns.get('commit.log_flush'), 1e6)} | "
                     f"{display(coverage.get('outside_handler_mean_ns'), 1e6)} |")
    return lines


def phase_lines(output, manifest):
    lines = ["", "## Request write phases (`/api/ops`)", "",
             "Counts and means cover committed write requests between two `/api/ops` snapshots outside the timed window.",
             "Count coverage does not identify individual requests. Dotted sub-phases overlap their parent.", "",
             "| Run / case | Write requests | Handler mean ms | Request commit mean ms | Largest request phase means ms |",
             "|---|---:|---:|---:|---|"]
    cases = []
    for run in manifest["runs"]:
        path = output / run["directory"] / "metrics.json"
        if not path.exists():
            continue
        metrics = json.loads(path.read_text())
        for case in REPORTED_WRITE_CASES:
            coverage = metrics.get(case, {}).get("phase_coverage")
            if not coverage:
                continue
            cases.append((f"{run['directory']} / {case}", coverage))
            wp = coverage.get("write_phases")
            if not wp or not wp.get("writes"):
                continue
            by_name = {item["phase"]: item["mean_ns"] / 1e6 for item in wp["phases"]}
            top = sorted(
                ((k, v) for k, v in by_name.items() if k != "handler" and "." not in k),
                key=lambda item: item[1],
                reverse=True,
            )[:4]
            detail = ", ".join(f"{name}={val:.3f}" for name, val in top) or "unreported"
            lines.append(
                f"| {run['directory']} / {case} | {wp['writes']} | "
                f"{display(by_name.get('handler'))} | {display(by_name.get('commit'))} | {detail} |"
            )
    return log_lines(cases) + lines + update_tail_lines(output, manifest)


def collect_native_phases(output):
    metrics = json.loads((output / "metrics.json").read_text())
    with gzip.open(output / "samples.jsonl.gz", "rt") as source:
        samples = [json.loads(line) for line in source]
    if any("error" in row for row in samples):
        raise ValueError("Native diagnostics contain rejected calls")
    cases = {}
    for case, metric in metrics.items():
        rows = [r for r in samples if r["case"] == case]
        expected = sum(r["kind"] == "write" for r in rows)
        if not expected:
            continue
        coverage = metric.get("phase_coverage") or {}
        wp = coverage.get("write_phases")
        if not wp or wp["writes"] != expected:
            raise ValueError(f"{case}: /api/ops write_phases count differs from successful write calls")
        writes = wp["writes"]
        log = coverage.get("commit_log") or {}
        by_name = {item["phase"]: item for item in wp["phases"]}
        request_phases = {
            name: {"reported": writes, "total": item["total_ns"] / 1000.0, "mean": item["mean_ns"] / 1000.0}
            for name, item in by_name.items()
            if name != "handler" and not name.startswith("commit.")
        }
        request_commit_phases = {
            name: {"reported": writes, "total": item["total_ns"] / 1000.0, "mean": item["mean_ns"] / 1000.0}
            for name, item in by_name.items()
            if name == "commit" or name.startswith("commit.")
        }
        slowest = [
            {
                "request_id": row["request_id"],
                "elapsed_ms": row["elapsed_ms"],
                "physical_requests": row.get("physical_requests"),
                "resident_stages_us": row.get("resident_stages_us"),
                "process_delta": row.get("process_delta"),
            }
            for row in sorted(rows, key=lambda item: item["elapsed_ms"], reverse=True)[:5]
        ] if case in ("update/1", "update/128") else []
        cases[case] = {
            "write_calls": expected,
            "write_requests": writes,
            "commit_log": coverage.get("commit_log"),
            "distinct_physical_commits": log.get("flushes"),
            "physical_mean_us": log.get("mean_flush_micros"),
            "handler_mean_us": by_name["handler"]["mean_ns"] / 1000.0 if "handler" in by_name else None,
            "request_phases_us": request_phases,
            "request_commit_mean_us": by_name["commit"]["mean_ns"] / 1000.0 if "commit" in by_name else None,
            "request_commit_phases_us": request_commit_phases,
            "slowest_requests": slowest,
        }
    if not cases:
        raise ValueError("The diagnostic capture contains no measured writes")
    return {
        "complete": True,
        "cases": cases,
        "scope": "Counts are case deltas. Physical commits count default-store log appends. "
                 "Request phases can share a commit turn. Dotted sub-phases overlap their parent.",
    }
