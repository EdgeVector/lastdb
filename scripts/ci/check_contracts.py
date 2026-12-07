#!/usr/bin/env python3
"""Unified CI runner for LastDB's canonical contract snapshots and compatibility gates.

Verifies all 6 committed snapshots under `contracts/snapshots/` (5 crate-generated
snapshots + `lastdb-api-surface.json`), rejects orphan snapshot files, checks TS/Rust
SDK binding parity, resolves PR / merged-PR break-approval labels live via GitHub API,
runs every breaking-change gate fail-closed, and writes a clean summary table followed
by detail subsections to `$GITHUB_STEP_SUMMARY`.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from contracts_lib import (
    ensure_base_commit,
    fetch_live_labels,
    git_show_base,
    run_oasdiff_breaking,
    run_oasdiff_changelog,
)
from openapi_extra_checks import diff_unreferenced_schemas

CRATE_SNAPSHOTS = (
    (
        "lastdb-cloud-relay.openapi.json",
        "LastDB Cloud Relay API",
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
        "lastdb-cloud.openapi.json",
        "LastDB Cloud API",
        "cargo run -p lastdb_cloud_api --features schema --bin lastdb-cloud-openapi",
    ),
)
SURFACE_SNAPSHOT = "lastdb-api-surface.json"
EXPECTED_SNAPSHOT_FILES = frozenset(name for name, _, _ in CRATE_SNAPSHOTS) | {SURFACE_SNAPSHOT}
CLOUD_CONTRACT = "contracts/snapshots/lastdb-cloud.openapi.json"
CLOUD_GENERATED_MARK = "Generated from the lastdb_cloud_api crate"


def check_orphan_snapshots() -> bool:
    snap_dir = Path("contracts/snapshots")
    actual = {p.name for p in snap_dir.iterdir()} if snap_dir.is_dir() else set()
    orphans = sorted(actual - EXPECTED_SNAPSHOT_FILES)
    if orphans:
        print(f"::error::Unexpected entry in contracts/snapshots/: {', '.join(orphans)}")
        return False
    return True


def check_snapshot_equality(generated_dir: Path) -> tuple[bool, dict[str, bool]]:
    ok = True
    matched: dict[str, bool] = {}
    for filename, _label, regen_cmd in CRATE_SNAPSHOTS:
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
                committed.splitlines(), generated.splitlines(),
                fromfile=f"contracts/snapshots/{filename}", tofile=str(generated_path), lineterm="",
            )
        )
        print("\n".join(diff[:120]))
        if len(diff) > 120:
            print(f"... ({len(diff) - 120} more diff lines truncated)")
        print(
            f"::error::contracts/snapshots/{filename} does not match crate output. "
            f"Run: python3 scripts/ci/sync_contracts.py --from-run <run_id> (or `{regen_cmd}`)."
        )
    return ok, matched


def check_cloud_contract(
    base: str, has_base: bool, head_file: Path, oasdiff: str, approved: bool, details_file: Path
) -> tuple[bool, str]:
    if not head_file.is_file():
        print(f"::error::LastDB Cloud API contract: missing generated file {head_file}")
        return False, "missing file"
    doc = json.loads(head_file.read_text(encoding="utf-8"))
    desc = str((doc.get("info") or {}).get("description", ""))
    paths, schemas = doc.get("paths") or {}, ((doc.get("components") or {}).get("schemas")) or {}
    errors: list[str] = []
    if CLOUD_GENERATED_MARK not in desc:
        errors.append("lastdb-cloud.openapi.json info.description missing crate marker")
    if len(paths) < 17:
        errors.append(f"lastdb-cloud.openapi.json defines only {len(paths)} paths (expected >= 17)")
    if len(schemas) < 20:
        errors.append(f"lastdb-cloud.openapi.json defines only {len(schemas)} schemas (expected >= 20)")
    if errors:
        for err in errors:
            print(f"::error::LastDB Cloud API contract: {err}")
        return False, "sanity check failed"

    print(f"LastDB Cloud API contract: valid ({len(paths)} paths, {len(schemas)} schemas)")
    if not has_base:
        return True, "no base"
    base_text = git_show_base(base, CLOUD_CONTRACT)
    if base_text is None or CLOUD_GENERATED_MARK not in base_text:
        print("LastDB Cloud API contract: first generated baseline (no prior generated snapshot)")
        return True, "first baseline"

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "cloud-base.json"
        base_path.write_text(base_text, encoding="utf-8")
        tool_ok, flagged, report = run_oasdiff_breaking(oasdiff, base_path, head_file)
        cl_ok, cl_report = run_oasdiff_changelog(oasdiff, base_path, head_file)
    if report:
        print(report)
    if not tool_ok or not cl_ok:
        err = report if not tool_ok else cl_report
        print(f"::error::LastDB Cloud API contract: {err}")
        return False, "oasdiff error"
    extra_breaking, _ = diff_unreferenced_schemas(json.loads(base_text), doc, rollback_safe=False)
    for item in extra_breaking:
        print(f"error [contract-extra]: {item}")
    if cl_report:
        print("LastDB Cloud API contract changelog:")
        print(cl_report)
        with details_file.open("a", encoding="utf-8") as out:
            out.write(f"\n### LastDB Cloud API Changes\n\n```text\n{cl_report}\n```\n")
    if not flagged and not extra_breaking:
        print("LastDB Cloud API contract: no breaking changes")
        return True, "changed (compatible)" if cl_report else "unchanged"
    if approved:
        print("LastDB Cloud API contract: breaking change approved by label lastdb-cloud-api-break-approved")
        return True, "approved (lastdb-cloud-api-break-approved)"
    print(
        "::error::The LastDB Cloud API contract changed in a way that breaks deployed CLIs. "
        "Prefer expand-and-contract on LastDB Cloud first; an intentional break requires label "
        "`lastdb-cloud-api-break-approved`."
    )
    return False, "breaking change"


def run_gate(cmd: list[str], name: str) -> bool:
    print(f"\n=== {name} ===", flush=True)
    return subprocess.run(cmd, check=False).returncode == 0


def changed_vs_base(base: str, has_base: bool, filename: str, current_path: Path) -> str:
    if not has_base:
        return "n/a (no base)"
    if not current_path.is_file():
        return "missing"
    prior = git_show_base(base, f"contracts/snapshots/{filename}")
    if prior is None:
        return "added"
    return "unchanged" if prior == current_path.read_text(encoding="utf-8") else "changed"


def write_summary(rows: list[tuple[str, str, str, str, str]], details_file: Path) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file:
        return
    lines = [
        "## Canonical Contracts Gate",
        "",
        "| Contract | Snapshot / Check | Diff vs Base | Snapshot Match | Compatibility Gate |",
        "|---|---|---|---|---|",
    ]
    for label, filename, delta, match_state, gate_state in rows:
        lines.append(f"| {label} | `{filename}` | {delta} | {match_state} | {gate_state} |")
    lines.append("")
    details = details_file.read_text(encoding="utf-8").strip() if details_file.is_file() else ""
    with Path(summary_file).open("a", encoding="utf-8") as out:
        out.write("\n".join(lines) + "\n")
        if details:
            out.write("\n" + details + "\n")


def _resolve_labels(args: argparse.Namespace) -> set[str]:
    fallback: set[str] = set()
    if args.relay_break_approved:
        fallback.add("relay-contract-break-approved")
    if args.app_api_break_approved:
        fallback.add("lastdb-app-api-break-approved")
    if args.owner_break_approved:
        fallback.add("lastdb-owner-api-break-approved")
    if args.disk_format_break_approved:
        fallback.add("disk-format-break-approved")
    if args.cloud_break_approved:
        fallback.add("lastdb-cloud-api-break-approved")
    return fetch_live_labels(
        repo=os.environ.get("GITHUB_REPOSITORY", ""),
        event_name=os.environ.get("GITHUB_EVENT_NAME", ""),
        pr_number=os.environ.get("PR_NUMBER", ""),
        head_sha=os.environ.get("HEAD_SHA", ""),
        fallback=fallback,
        base_sha=args.base,
    )


def _run_gates(
    args: argparse.Namespace,
    has_base: bool,
    labels: set[str],
    matched: dict[str, bool],
    scratch: Path,
) -> bool:
    details_file = scratch / "details.md"
    lastdb_status_path = scratch / "lastdb_status.json"

    relay_cmd = [
        sys.executable, "scripts/ci/relay_contract_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "lastdb-cloud-relay.openapi.json"),
        "--oasdiff", args.oasdiff,
    ]
    if "relay-contract-break-approved" in labels:
        relay_cmd.append("--break-approved")
    relay_ok = run_gate(relay_cmd, "LastDB Cloud Relay API contract")

    lastdb_cmd = [
        sys.executable, "scripts/ci/lastdb_api_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "lastdb-app-api.openapi.json"),
        "--owner-head-file", str(args.generated_dir / "lastdb-owner-api.openapi.json"),
        "--oasdiff", args.oasdiff,
        "--status-json", str(lastdb_status_path),
        "--details-file", str(details_file),
    ]
    if "lastdb-app-api-break-approved" in labels:
        lastdb_cmd.append("--break-approved")
    if "lastdb-owner-api-break-approved" in labels:
        lastdb_cmd.append("--owner-break-approved")
    lastdb_ok = run_gate(lastdb_cmd, "LastDB App & Owner Socket API contracts")
    lastdb_states = (
        json.loads(lastdb_status_path.read_text(encoding="utf-8"))
        if lastdb_status_path.is_file()
        else {"app_ok": lastdb_ok, "owner_ok": lastdb_ok}
    )

    disk_cmd = [
        sys.executable, "scripts/ci/disk_format_breaking.py",
        "--base", args.base,
        "--head-file", str(args.generated_dir / "disk-format.manifest.json"),
        "--details-file", str(details_file),
    ]
    if "disk-format-break-approved" in labels:
        disk_cmd.append("--break-approved")
    disk_ok = run_gate(disk_cmd, "LastDB Disk Format contract")

    print("\n=== LastDB Cloud API contract ===", flush=True)
    cloud_ok, cloud_note = check_cloud_contract(
        args.base, has_base, args.generated_dir / "lastdb-cloud.openapi.json",
        args.oasdiff, "lastdb-cloud-api-break-approved" in labels, details_file,
    )

    surface_cmd = [sys.executable, "scripts/lints/api_surface.py", "--check"]
    if has_base:
        surface_cmd.extend(["--base", args.base])
    surface_ok = run_gate(surface_cmd, "LastDB Socket Surface & API_VERSION")

    sdk_checks = [
        run_gate([sys.executable, "scripts/lints/app_api_types.py", "--check"], "TypeScript SDK types"),
        run_gate([sys.executable, "scripts/lints/app_client_types.py", "--check"], "Rust App Client types"),
        run_gate([sys.executable, "scripts/lints/sdk_interface.py"], "SDK interface call table"),
    ]
    sdk_ok = all(sdk_checks)

    gate_states = {
        "lastdb-cloud-relay.openapi.json": "pass" if relay_ok else "FAIL",
        "lastdb-app-api.openapi.json": "pass" if lastdb_states["app_ok"] else "FAIL",
        "lastdb-owner-api.openapi.json": "pass" if lastdb_states["owner_ok"] else "FAIL",
        "disk-format.manifest.json": "pass" if disk_ok else "FAIL",
        "lastdb-cloud.openapi.json": f"pass ({cloud_note})" if cloud_ok else f"FAIL ({cloud_note})",
    }
    rows = [
        (
            label, filename,
            changed_vs_base(args.base, has_base, filename, args.generated_dir / filename),
            "match" if matched.get(filename) else "MISMATCH",
            gate_states[filename],
        )
        for filename, label, _cmd in CRATE_SNAPSHOTS
    ]
    rows.append((
        "LastDB Socket Surface", SURFACE_SNAPSHOT,
        changed_vs_base(args.base, has_base, SURFACE_SNAPSHOT, Path("contracts/snapshots") / SURFACE_SNAPSHOT),
        "match" if surface_ok else "MISMATCH",
        "pass" if surface_ok else "FAIL",
    ))
    rows.append((
        "SDK Contract Bindings", "TS + Rust generated types",
        "n/a", "match" if sdk_ok else "MISMATCH", "pass" if sdk_ok else "FAIL",
    ))
    write_summary(rows, details_file)
    return relay_ok and lastdb_ok and disk_ok and cloud_ok and surface_ok and sdk_ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit SHA (PR base or push before SHA)")
    parser.add_argument("--generated-dir", required=True, type=Path, help="directory with generated snapshots")
    parser.add_argument("--oasdiff", required=True, help="path to pinned oasdiff binary")
    parser.add_argument("--relay-break-approved", action="store_true")
    parser.add_argument("--app-api-break-approved", action="store_true")
    parser.add_argument("--owner-break-approved", action="store_true")
    parser.add_argument("--disk-format-break-approved", action="store_true")
    parser.add_argument("--cloud-break-approved", action="store_true")
    args = parser.parse_args()

    try:
        has_base = ensure_base_commit(args.base)
    except RuntimeError as exc:
        print(f"::error::contracts: {exc}")
        return 1

    labels = _resolve_labels(args)
    orphans_ok = check_orphan_snapshots()
    snaps_ok, matched = check_snapshot_equality(args.generated_dir)
    with tempfile.TemporaryDirectory() as scratch:
        gates_ok = _run_gates(args, has_base, labels, matched, Path(scratch))
    return 0 if (orphans_ok and snaps_ok and gates_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
