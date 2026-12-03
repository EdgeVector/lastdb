#!/usr/bin/env python3
"""Unified CI runner for LastDB's canonical contract snapshots and compatibility gates.

Verifies all generated snapshots under `contracts/snapshots/` match the candidate files
produced by the crates under `contracts/`, runs each contract's breaking-change or
tracked-changelog gate against the PR base commit, and writes a single PR contract
summary table to `$GITHUB_STEP_SUMMARY`.
"""

import argparse
import difflib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

SNAPSHOTS = (
    (
        "exemem-relay.openapi.json",
        "Exemem Relay API",
        "cargo run -p relay_protocol --features schema --bin relay-protocol-openapi",
    ),
    (
        "lastdb-app-api.openapi.json",
        "LastDB App API (Tier 1)",
        "cargo run -p lastdb_api --features schema --bin lastdb-api-openapi",
    ),
    (
        "lastdb-owner-api.openapi.json",
        "LastDB Owner Socket API (Tier 2)",
        "cargo run -p lastdb_api --features schema --bin lastdb-api-openapi -- --owner",
    ),
    (
        "disk-format.manifest.json",
        "LastDB Disk Format",
        "cargo run -p disk_format --features schema --bin disk-format-manifest",
    ),
    (
        "exemem-cloud.openapi.json",
        "Exemem Cloud API",
        "cargo run -p exemem_cloud_api --features schema --bin exemem-cloud-openapi",
    ),
)

CLOUD_CONTRACT = "contracts/snapshots/exemem-cloud.openapi.json"
CLOUD_GENERATED_MARK = "Generated from the exemem_cloud_api crate"


def base_file(base: str, rel_path: str) -> str | None:
    if not base or set(base) == {"0"}:
        return None
    shown = subprocess.run(
        ["git", "show", f"{base}:{rel_path}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return shown.stdout if shown.returncode == 0 else None


def check_snapshot_equality(generated_dir: Path) -> tuple[bool, dict[str, bool]]:
    ok = True
    matched: dict[str, bool] = {}
    for filename, _label, regen_cmd in SNAPSHOTS:
        committed_path = Path("contracts/snapshots") / filename
        generated_path = generated_dir / filename
        if not generated_path.is_file():
            print(f"::error::Missing generated contract snapshot: {generated_path}")
            matched[filename] = False
            ok = False
            continue
        committed = committed_path.read_text(encoding="utf-8") if committed_path.is_file() else ""
        generated = generated_path.read_text(encoding="utf-8")
        if committed == generated:
            matched[filename] = True
            print(f"snapshot match: contracts/snapshots/{filename}")
            continue
        matched[filename] = False
        ok = False
        diff = list(
            difflib.unified_diff(
                committed.splitlines(),
                generated.splitlines(),
                fromfile=f"contracts/snapshots/{filename}",
                tofile=str(generated_path),
                lineterm="",
            )
        )
        print("\n".join(diff[:120]))
        if len(diff) > 120:
            print(f"... ({len(diff) - 120} more diff lines truncated)")
        print(
            f"::error::contracts/snapshots/{filename} does not match crate output. "
            f"Run: {regen_cmd} > contracts/snapshots/{filename} (or take the contracts-snapshots artifact)."
        )
    return ok, matched


def check_cloud_contract(base: str, head_file: Path, oasdiff: str) -> tuple[bool, str]:
    doc = json.loads(head_file.read_text(encoding="utf-8"))
    desc = str((doc.get("info") or {}).get("description", ""))
    paths = doc.get("paths") or {}
    schemas = ((doc.get("components") or {}).get("schemas")) or {}
    errors: list[str] = []
    if CLOUD_GENERATED_MARK not in desc:
        errors.append("exemem-cloud.openapi.json info.description missing crate marker")
    if len(paths) < 17:
        errors.append(f"exemem-cloud.openapi.json defines only {len(paths)} paths (expected >= 17)")
    if len(schemas) < 20:
        errors.append(f"exemem-cloud.openapi.json defines only {len(schemas)} schemas (expected >= 20)")
    if errors:
        for err in errors:
            print(f"::error::exemem cloud API contract: {err}")
        return False, "sanity check failed"

    print(f"exemem cloud API contract: valid ({len(paths)} paths, {len(schemas)} schemas)")
    base_text = base_file(base, CLOUD_CONTRACT)
    if base_text is None or CLOUD_GENERATED_MARK not in base_text:
        print("exemem cloud API contract: first generated baseline (no prior generated snapshot)")
        return True, "first baseline"

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "cloud-base.json"
        base_path.write_text(base_text, encoding="utf-8")
        res = subprocess.run(
            [oasdiff, "changelog", str(base_path), str(head_file), "--format", "text"],
            capture_output=True,
            text=True,
            check=False,
        )
    report = (res.stdout + res.stderr).strip()
    if report:
        print("exemem cloud API contract changelog (tracked):")
        print(report)
        summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_file:
            with Path(summary_file).open("a", encoding="utf-8") as out:
                out.write("\n### Exemem Cloud API Changes\n\n```text\n")
                out.write(report + "\n```\n")
        return True, "tracked changes"
    print("exemem cloud API contract: no changes against base")
    return True, "no changes"


def run_gate(cmd: list[str], name: str) -> bool:
    print(f"\n=== {name} ===", flush=True)
    res = subprocess.run(cmd, check=False)
    return res.returncode == 0


def changed_vs_base(base: str, filename: str, generated_dir: Path) -> str:
    if not base or set(base) == {"0"}:
        return "n/a (no base)"
    prior = base_file(base, f"contracts/snapshots/{filename}")
    if prior is None:
        return "added"
    current = (generated_dir / filename).read_text(encoding="utf-8")
    return "unchanged" if prior == current else "changed"


def write_summary(rows: list[tuple[str, str, str, str, str]]) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file:
        return
    lines = [
        "## Canonical Contracts Gate",
        "",
        "| Contract | Snapshot | Diff vs Base | Snapshot Match | Compatibility Gate |",
        "|---|---|---|---|---|",
    ]
    for label, filename, delta, match_state, gate_state in rows:
        lines.append(f"| {label} | `{filename}` | {delta} | {match_state} | {gate_state} |")
    lines.append("")
    with Path(summary_file).open("a", encoding="utf-8") as out:
        out.write("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--base", required=True, help="base commit SHA (PR base or push before SHA; empty on dispatch)"
    )
    parser.add_argument("--generated-dir", required=True, type=Path, help="directory with generated snapshots")
    parser.add_argument("--oasdiff", required=True, help="path to pinned oasdiff binary")
    parser.add_argument("--relay-break-approved", action="store_true")
    parser.add_argument("--app-api-break-approved", action="store_true")
    parser.add_argument("--disk-format-break-approved", action="store_true")
    args = parser.parse_args()

    snaps_ok, matched = check_snapshot_equality(args.generated_dir)

    relay_cmd = [
        sys.executable, "scripts/ci/relay_contract_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "exemem-relay.openapi.json"),
        "--oasdiff", args.oasdiff,
    ]
    if args.relay_break_approved:
        relay_cmd.append("--break-approved")
    relay_ok = run_gate(relay_cmd, "Exemem Relay API contract")

    lastdb_cmd = [
        sys.executable, "scripts/ci/lastdb_api_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "lastdb-app-api.openapi.json"),
        "--owner-head-file", str(args.generated_dir / "lastdb-owner-api.openapi.json"),
        "--oasdiff", args.oasdiff,
    ]
    if args.app_api_break_approved:
        lastdb_cmd.append("--break-approved")
    lastdb_ok = run_gate(lastdb_cmd, "LastDB App & Owner Socket API contracts")

    disk_cmd = [
        sys.executable, "scripts/ci/disk_format_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "disk-format.manifest.json"),
    ]
    if args.disk_format_break_approved:
        disk_cmd.append("--break-approved")
    disk_ok = run_gate(disk_cmd, "LastDB Disk Format contract")

    print("\n=== Exemem Cloud API contract ===")
    cloud_ok, cloud_note = check_cloud_contract(
        args.base, args.generated_dir / "exemem-cloud.openapi.json", args.oasdiff
    )

    gate_states = {
        "exemem-relay.openapi.json": "pass" if relay_ok else "FAIL",
        "lastdb-app-api.openapi.json": "pass" if lastdb_ok else "FAIL",
        "lastdb-owner-api.openapi.json": "pass" if lastdb_ok else "FAIL",
        "disk-format.manifest.json": "pass" if disk_ok else "FAIL",
        "exemem-cloud.openapi.json": f"pass ({cloud_note})" if cloud_ok else f"FAIL ({cloud_note})",
    }
    rows = [
        (
            label,
            filename,
            changed_vs_base(args.base, filename, args.generated_dir),
            "match" if matched.get(filename) else "MISMATCH",
            gate_states[filename],
        )
        for filename, label, _cmd in SNAPSHOTS
    ]
    write_summary(rows)

    return 0 if (snaps_ok and relay_ok and lastdb_ok and disk_ok and cloud_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
