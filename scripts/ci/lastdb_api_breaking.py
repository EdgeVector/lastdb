#!/usr/bin/env python3
"""Check LastDB Unix-socket OpenAPI contracts (Tier 1 App API + Tier 2 Owner API).

- Tier 1 (`contracts/snapshots/lastdb-app-api.openapi.json`): additions-only under `/v1/*`
  and `/v1/x/*` via pinned `oasdiff breaking --fail-on WARN`. An intentional reviewed break
  requires the PR label `lastdb-app-api-break-approved`.
- Tier 2 (`contracts/snapshots/lastdb-owner-api.openapi.json`): version parity against
  `lastdb-api-surface.json`, full route coverage of all non-`/v1/*` routes and `ops/scan.rs`
  labels, and a non-blocking tracked diff summary via `oasdiff changelog` (surface changes
  are gated by `API_VERSION` in `scripts/lints/api_surface.py`).
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

APP_CONTRACT = "contracts/snapshots/lastdb-app-api.openapi.json"
OWNER_CONTRACT = "contracts/snapshots/lastdb-owner-api.openapi.json"
SURFACE = "contracts/snapshots/lastdb-api-surface.json"
OPS_SCAN = "lastdb_node/src/host/ops/scan.rs"
GENERATED_MARK = "Generated from the lastdb_api crate"


def base_file(base: str, path: str) -> str | None:
    shown = subprocess.run(
        ["git", "show", f"{base}:{path}"], capture_output=True, text=True, check=False
    )
    return shown.stdout if shown.returncode == 0 else None


def check_surface_version(head_path: Path, label: str) -> str | None:
    surface = json.loads(Path(SURFACE).read_text(encoding="utf-8"))
    head = json.loads(head_path.read_text(encoding="utf-8"))
    want = str(surface["api_version"])
    got = str((head.get("info") or {}).get("version", ""))
    if got != want:
        return f"{label}: info.version is {got!r}; {SURFACE} api_version is {want!r}"
    return None


def check_owner_coverage(owner_head: Path, app_head: Path) -> list[str]:
    surface = json.loads(Path(SURFACE).read_text(encoding="utf-8"))
    owner_spec = json.loads(owner_head.read_text(encoding="utf-8"))
    app_spec = json.loads(app_head.read_text(encoding="utf-8"))
    owner_paths = set(owner_spec.get("paths") or {})
    app_paths = set(app_spec.get("paths") or {})
    errors: list[str] = []

    expected_surface = {
        "/api/schema/{name}" if r == "/api/schema" else r
        for r in surface["routes"]
        if not r.startswith("/v1/")
    }
    missing_surface = sorted(expected_surface - owner_paths)
    if missing_surface:
        errors.append(f"owner OpenAPI omits served routes: {', '.join(missing_surface)}")

    scan_text = Path(OPS_SCAN).read_text(encoding="utf-8")
    known_labels = set(re.findall(r'"(/(?:health|api|v1)[^"]*)"', scan_text))
    missing_scan = []
    for path in sorted(owner_paths | app_paths):
        normalized = path.replace("{name}", "{schema}")
        if normalized not in known_labels:
            missing_scan.append(path)
    if missing_scan:
        errors.append(f"{OPS_SCAN} omits route label(s): {', '.join(missing_scan)}")
    return errors


def check_app_breaking(base: str, head_file: Path, oasdiff: str, approved: bool) -> int:
    if not base or set(base) == {"0"}:
        print("lastdb app API contract: no base commit; nothing to compare")
        return 0
    text = base_file(base, APP_CONTRACT)
    if text is None:
        print(f"lastdb app API contract: {base} has no {APP_CONTRACT}; nothing to compare")
        return 0
    if GENERATED_MARK not in text:
        print(
            f"lastdb app API contract: the base file at {base} was written by hand; "
            "this change makes it generated, so there is no generated contract to compare"
        )
        return 0

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "base.json"
        base_path.write_text(text, encoding="utf-8")
        result = subprocess.run(
            [oasdiff, "breaking", str(base_path), str(head_file), "--fail-on", "WARN", "--format", "text"],
            capture_output=True, text=True, check=False,
        )
    report = (result.stdout + result.stderr).strip()
    if report:
        print(report)
    if result.returncode == 0:
        print("lastdb app API contract: additions only")
        return 0
    if approved:
        print("lastdb app API contract: breaking change approved by label lastdb-app-api-break-approved")
        return 0
    print(
        "::error::The LastDB App API contract changed in a way that breaks installed apps. "
        "Tier 1 (/v1/* and /v1/x/*) is additions-only; an intentional break requires the "
        "label lastdb-app-api-break-approved and raising MIN_SUPPORTED_APP_API_VERSION when needed."
    )
    return 1


def report_owner_changelog(base: str, owner_head: Path, oasdiff: str) -> None:
    if not base or set(base) == {"0"}:
        return
    text = base_file(base, OWNER_CONTRACT)
    if text is None or GENERATED_MARK not in text:
        print(f"lastdb owner API contract: {base} has no generated {OWNER_CONTRACT}; first baseline")
        return
    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "owner-base.json"
        base_path.write_text(text, encoding="utf-8")
        result = subprocess.run(
            [oasdiff, "changelog", str(base_path), str(owner_head), "--format", "text"],
            capture_output=True, text=True, check=False,
        )
    report = (result.stdout + result.stderr).strip()
    if report:
        print("lastdb owner API contract changelog (Tier 2, tracked against API_VERSION):")
        print(report)
        summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_file:
            with Path(summary_file).open("a", encoding="utf-8") as out:
                out.write("\n### Tier 2 Owner Socket API Changes\n\n```text\n")
                out.write(report + "\n```\n")
    else:
        print("lastdb owner API contract: no changes against base")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated App API contract")
    parser.add_argument("--owner-head-file", type=Path, help="generated Owner API contract")
    parser.add_argument("--oasdiff", required=True, help="path to the pinned oasdiff binary")
    parser.add_argument(
        "--break-approved",
        action="store_true",
        help="the pull request carries lastdb-app-api-break-approved",
    )
    args = parser.parse_args()

    errors: list[str] = []
    if err := check_surface_version(args.head_file, "lastdb app API contract"):
        errors.append(err)
    if args.owner_head_file:
        if err := check_surface_version(args.owner_head_file, "lastdb owner API contract"):
            errors.append(err)
        errors.extend(check_owner_coverage(args.owner_head_file, args.head_file))
    if errors:
        for err in errors:
            print(f"::error::{err}")
        return 1

    status = check_app_breaking(args.base, args.head_file, args.oasdiff, args.break_approved)
    if args.owner_head_file:
        report_owner_changelog(args.base, args.owner_head_file, args.oasdiff)
    return status


if __name__ == "__main__":
    sys.exit(main())
