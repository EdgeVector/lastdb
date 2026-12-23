#!/usr/bin/env python3
"""Enforce candidate-only 1.5x v2 disk budget and absolute latency limits when baseline fails to compile."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import signal
import statistics
import subprocess
import sys
import types

import disk_budget
from limits import LIMITS, NORMALIZED_LIMITS
from node import file_hash, home_format_line, publish_summary, save
from report import MEASURES
from run import host_details, interrupted, measure, recipe_for
from tail_report import speed_repeat, tail_lines, validate_repeat
from workload import PROFILES

DRIVER_FILES = (
    "run.py", "node.py", "drafts.py", "workload.py", "phases.py", "report.py", "artifact.py",
    "build.py", "growth.py", "growth_report.py", "disk_budget.py",
    "process_counters.py", "commit_timing.py", "limits.py", "candidate_gate.py",
    "tail_report.py", "mixed_timing.py", "client_processes.py",
)


def _require_hosted_runner(parser):
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        parser.error("Candidate-only verification requires a GitHub-hosted Actions runner")


def run_candidate(parser, args):
    _require_hosted_runner(parser)
    for name, value in (("candidate_revision", args.candidate_revision), ("driver_revision", args.driver_revision)):
        if not value or not re.fullmatch(r"[0-9a-f]{40}", value):
            parser.error(f"{name} must be a complete 40-character commit SHA")
    signal.signal(signal.SIGTERM, interrupted)
    output_dir = args.output.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / "benchmark.json"
    if manifest_path.exists():
        parser.error("The output already contains a benchmark; select a fresh output directory")
    binary = args.candidate.resolve(strict=True)
    version = subprocess.check_output([str(binary), "--version"], text=True, timeout=10).strip()
    if f"bench-{args.candidate_revision}" not in version:
        parser.error("The candidate executable version differs from the selected revision")
    recipe = recipe_for(types.SimpleNamespace(
        profile=args.profile, native_timing=False, growth_only=False,
        disk_budget_only=(args.lane == "disk"), pairs=args.pairs,
        baseline_workers=0, candidate_workers=args.candidate_workers,
    ))
    if args.speed_confirmation:
        if args.lane != "speed":
            parser.error("Speed confirmation requires the speed workload")
        recipe = speed_repeat(recipe)
    manifest = {
        "format_version": 1, "candidate_only": True, "lane": args.lane,
        "profile": args.profile, "recipe": recipe, "driver_revision": args.driver_revision,
        "host": host_details(), "runs": [], "complete": False,
        "binaries": {"candidate": {
            "path": str(binary), "sha256": file_hash(binary),
            "revision": args.candidate_revision, "version": version,
        }},
        "drivers": {name: file_hash(Path(__file__).parent / name) for name in DRIVER_FILES},
    }
    save(manifest_path, manifest)
    for pair in range(recipe["pairs"]):
        pair_dir = output_dir / f"pair-{pair}-candidate"
        pair_dir.mkdir()
        print(json.dumps({"pair": pair, "version": "candidate", "profile": args.profile}), flush=True)
        entry = {
            "pair": pair, "label": "candidate", "directory": pair_dir.name,
            "uds_workers": args.candidate_workers,
            **measure(binary, args.candidate_revision, recipe, pair_dir, args.candidate_workers),
        }
        manifest["runs"].append(entry)
        save(manifest_path, manifest)
        if not entry["complete"]:
            print(json.dumps(entry), flush=True)
            return 1
    manifest["complete"] = True
    save(manifest_path, manifest)
    return 0


def _speed_medians(output_dir, manifest):
    runs_by_pair = {}
    for run in manifest["runs"]:
        if not run["complete"] or run["label"] != "candidate":
            raise ValueError("A candidate speed measurement did not complete")
        runs_by_pair[run["pair"]] = json.loads((output_dir / run["directory"] / "metrics.json").read_text())
    pairs = set(range(manifest["recipe"]["pairs"]))
    if set(runs_by_pair) != pairs:
        raise ValueError("The candidate speed measurements lack complete pairs")
    cases = set(runs_by_pair[0])
    if not cases or any(set(run) != cases for run in runs_by_pair.values()):
        raise ValueError("The measured cases differ across candidate pairs")
    medians = {}
    for case in sorted(cases):
        samples = [runs_by_pair[p][case] for p in sorted(pairs)]
        if any(s["errors"] or not s["requests"] or s["p95_ms"] is None for s in samples):
            raise ValueError(f"{case} contains an invalid candidate measurement")
        medians[case] = {name: statistics.median(s[name] for s in samples) for name in MEASURES}
    return medians


def _direct_breaches(medians):
    return {
        (case, name)
        for case, limits in LIMITS.items() if case in medians
        for name, limit in limits.items()
        if (case, name) not in NORMALIZED_LIMITS and medians[case][name] > limit
    }


def confirm_candidate_speed(parser, output_dir):
    _require_hosted_runner(parser)
    manifest = json.loads((output_dir / "benchmark.json").read_text())
    if not manifest["complete"]:
        raise ValueError("The candidate speed measurement did not complete")
    medians = _speed_medians(output_dir, manifest)
    suspects = sorted(_direct_breaches(medians))
    save(output_dir / "repeat-plan.json", {
        "kind": "speed", "candidate_only": True, "suspects": suspects, "max_repeats": 1,
    })
    if not suspects:
        print("No candidate absolute-limit breaches; skip the confirmation run.", flush=True)
        return 0
    cand = manifest["binaries"]["candidate"]
    cmd = [
        sys.executable, str(Path(__file__).resolve()), "measure", "--lane", "speed", "--speed-confirmation",
        "--profile", manifest["profile"], "--pairs", str(manifest["recipe"]["pairs"]),
        "--candidate", cand["path"], "--candidate-revision", cand["revision"],
        "--candidate-workers", str(manifest["recipe"]["uds_workers"]["candidate"]),
        "--driver-revision", manifest["driver_revision"],
        "--output", str(output_dir / "confirmation"),
    ]
    subprocess.run(cmd, check=True)
    return 0


def _evaluate_disk(output_dir, manifest):
    recipe = manifest["recipe"]
    if recipe.get("disk_budget") is not True or len(manifest["runs"]) != 1:
        raise ValueError("Candidate disk budget requires one complete run")
    run = manifest["runs"][0]
    if not run["complete"] or run["label"] != "candidate":
        raise ValueError("The candidate disk budget run did not complete")
    directory = output_dir / run["directory"]
    cases = json.loads((directory / "growth.json").read_text())
    if set(cases) != set(disk_budget.CASES):
        raise ValueError("The disk budget cases differ from the recipe")
    deleted = json.loads((directory / "delete/growth.json").read_text())
    cleanup = json.loads((directory / "delete/cleanup.json").read_text())
    if (deleted != {"delete": cases["delete"]}
            or cleanup.get("daemon_stopped") is not True or not cleanup.get("removed")):
        raise ValueError("The separate delete case lacks matching results and complete cleanup")
    summary = {}
    for case in disk_budget.CASES:
        disk_budget.validate(case, cases[case], recipe["growth"])
        summary[case] = {"candidate": {name: cases[case]["metrics"][name] for name in disk_budget.MEASURES}}
    return summary


def _render_disk_summary(output_dir, manifest, summary, exceeded):
    lines = [
        "# LastDB v2 disk size budget — candidate-only 1.5× total limit (baseline failed to compile)", "",
        f"Required limit: **{'FAIL' if exceeded else 'PASS'}**. One candidate pass; no repeat.", "",
        f"Profile: **{manifest['profile']}**.  ",
        f"Candidate: `{manifest['binaries']['candidate']['revision']}`  ",
        f"Driver: `{manifest['driver_revision']}`  ",
        home_format_line(output_dir, manifest), "",
        "| Case | Logical MiB | Database disk MiB | Final ratio | Maximum ratio | Room MiB |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for case, item in summary.items():
        c = item["candidate"]
        lines.append(
            f"| {case} | {c['stored_record_bytes'] / 2**20:.3f} | {c['retained_disk_bytes'] / 2**20:.3f} | "
            f"{c['disk_to_logical_ratio']:.6f}× | {c['max_disk_to_logical_ratio']:.6f}× | "
            f"{c['limit_headroom_bytes'] / 2**20:.3f} |"
        )
    return "\n".join(lines) + "\n"


def report_candidate(args):
    if args.lane == "disk":
        exceeded, summary = False, {}
        try:
            manifest = json.loads((args.output / "benchmark.json").read_text())
            if not manifest["complete"] or args.job_status != "success":
                raise ValueError("The candidate disk budget measurement did not complete")
            summary = _evaluate_disk(args.output, manifest)
            save(args.output / "comparison.json", summary)
            exceeded = any(i["candidate"]["max_disk_to_logical_ratio"] > disk_budget.LIMIT for i in summary.values())
            text, complete = _render_disk_summary(args.output, manifest, summary, exceeded), True
        except (OSError, ValueError, KeyError, TypeError, ZeroDivisionError) as failure:
            text = f"# LastDB v2 disk size budget — incomplete\n\n{type(failure).__name__}: {failure}\n"
            complete = False
        publish_summary(args.output, text)
        for case, item in summary.items():
            ratio = item["candidate"]["max_disk_to_logical_ratio"]
            if ratio > disk_budget.LIMIT:
                print(f"::error title=Required disk size limit exceeded::{case}: {ratio:.6f}x exceeds {disk_budget.LIMIT}x")
        return 0 if complete and not exceeded else 1

    failed_rows = []
    try:
        manifest = json.loads((args.output / "benchmark.json").read_text())
        if not manifest["complete"] or args.job_status != "success" or args.confirmation_status != "success":
            raise ValueError("The candidate speed measurement or confirmation did not complete")
        first = _speed_medians(args.output, manifest)
        initial_breaches = sorted(_direct_breaches(first))
        second = {}
        if initial_breaches:
            conf_manifest = json.loads((args.output / "confirmation/benchmark.json").read_text())
            if not conf_manifest["complete"]:
                raise ValueError("The candidate confirmation run did not complete")
            validate_repeat(manifest, conf_manifest, "speed")
            second = _speed_medians(args.output / "confirmation", conf_manifest)
            if set(first) != set(second):
                raise ValueError("The candidate confirmation measured different cases")
        rows = []
        for case, name in initial_breaches:
            limit = LIMITS[case][name]
            repeat_val = second[case][name] if second else None
            rows.append({
                "case": case, "metric": name, "limit": limit,
                "first_candidate": first[case][name], "repeat_candidate": repeat_val,
                "failed": repeat_val is not None and repeat_val > limit,
            })
        save(args.output / "limit-decision.json", {"candidate_only": True, "results": rows})
        failed_rows = [r for r in rows if r["failed"]]
        lines = [
            "# LastDB candidate response-time limits (baseline failed to compile)", "",
            f"Profile: **{manifest['profile']}**. Pairs: **{manifest['recipe']['pairs']}**.",
            f"Candidate: `{manifest['binaries']['candidate']['revision']}`  ",
            f"Driver: `{manifest['driver_revision']}`", "",
            home_format_line(args.output, manifest), "",
            "| Case | Measure | Limit ms | Candidate ms | Status |",
            "|---|---|---:|---:|---|",
        ]
        for case, limits in LIMITS.items():
            if case not in first:
                continue
            for name, limit in limits.items():
                val = first[case][name]
                if (case, name) in NORMALIZED_LIMITS:
                    status = "n/a (normalized gate requires baseline)"
                else:
                    status = "PASS" if val <= limit else "BREACH (checked in repeat)"
                lines.append(f"| {case} | {name} | {limit:.1f} | {val:.3f} | {status} |")
        if second:
            lines.extend(["", f"Repeated on {conf_manifest['recipe']['pairs']} fresh candidate homes.", "",
                          "| Case | Measure | First ms | Repeat ms | Result |", "|---|---|---:|---:|---|"])
            for row in rows:
                lines.append(f"| {row['case']} | {row['metric']} | {row['first_candidate']:.3f} | "
                             f"{row['repeat_candidate']:.3f} | {'FAIL' if row['failed'] else 'Cleared'} |")
        flagged = {case for case, _ in initial_breaches} | {case for case, _ in _direct_breaches(second)}
        lines.append(tail_lines(args.output, manifest, bool(second), flagged))
        text, complete = "\n".join(lines) + "\n", True
    except (OSError, ValueError, KeyError, TypeError, ZeroDivisionError) as failure:
        text = f"# LastDB candidate benchmarks — incomplete\n\n{type(failure).__name__}: {failure}\n"
        complete = False
    publish_summary(args.output, text)
    for row in failed_rows:
        print(f"::error title=Absolute response-time limit::{row['case']} {row['metric']} "
              f"candidate {row['first_candidate']:.3f} then {row['repeat_candidate']:.3f} ms exceeds {row['limit']:.1f} ms")
    return 0 if complete and not failed_rows else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    m = sub.add_parser("measure")
    m.add_argument("--lane", choices=("disk", "speed"), required=True)
    m.add_argument("--candidate", type=Path, required=True)
    m.add_argument("--candidate-revision", required=True)
    m.add_argument("--candidate-workers", type=int, choices=(0, 4, 8, 16, 32), default=0)
    m.add_argument("--driver-revision", required=True)
    m.add_argument("--profile", choices=PROFILES, default="standard")
    m.add_argument("--pairs", type=int, choices=range(1, 7))
    m.add_argument("--speed-confirmation", action="store_true")
    m.add_argument("--output", type=Path, required=True)
    c = sub.add_parser("confirm")
    c.add_argument("--output", type=Path, required=True)
    r = sub.add_parser("report")
    r.add_argument("--lane", choices=("disk", "speed"), required=True)
    r.add_argument("--output", type=Path, required=True)
    r.add_argument("--job-status", required=True)
    r.add_argument("--confirmation-status", default="success")
    args = parser.parse_args()
    if args.command == "measure":
        return run_candidate(parser, args)
    if args.command == "confirm":
        return confirm_candidate_speed(parser, args.output)
    return report_candidate(args)


if __name__ == "__main__":
    raise SystemExit(main())
