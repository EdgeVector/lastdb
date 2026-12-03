#!/usr/bin/env python3
"""Refuse a breaking change to the LastDB App API contract.

contracts/snapshots/lastdb-app-api.openapi.json is generated from the lastdb_api crate
(the `lastdb_app_api_contract` job checks snapshot equality first). This compares the base
commit's generated snapshot with the candidate using a pinned oasdiff and fails on any
change rated WARN or ERR: under Tier 1 (`/v1/*` and `/v1/x/*`), changes may only add.

The label `lastdb-app-api-break-approved` allows an intentional reviewed breaking change or
schema tightening through. A base file that was written by hand (missing the crate
generation marker) or absent at the new path is not compared.
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

CONTRACT = "contracts/snapshots/lastdb-app-api.openapi.json"
SURFACE = "contracts/snapshots/lastdb-api-surface.json"
GENERATED_MARK = "Generated from the lastdb_api crate"


def base_file(base: str) -> str | None:
    shown = subprocess.run(
        ["git", "show", f"{base}:{CONTRACT}"], capture_output=True, text=True, check=False
    )
    return shown.stdout if shown.returncode == 0 else None


def check_surface_version(head_path: Path) -> str | None:
    surface = json.loads(Path(SURFACE).read_text(encoding="utf-8"))
    head = json.loads(head_path.read_text(encoding="utf-8"))
    want = str(surface["api_version"])
    got = str((head.get("info") or {}).get("version", ""))
    if got != want:
        return f"info.version is {got!r}; {SURFACE} api_version is {want!r}"
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated contract")
    parser.add_argument("--oasdiff", required=True, help="path to the pinned oasdiff binary")
    parser.add_argument("--break-approved", action="store_true",
                        help="the pull request carries lastdb-app-api-break-approved")
    args = parser.parse_args()

    version_error = check_surface_version(args.head_file)
    if version_error:
        print(f"::error::lastdb app API contract: {version_error}")
        return 1

    if not args.base or set(args.base) == {"0"}:
        print("lastdb app API contract: no base commit; nothing to compare")
        return 0
    text = base_file(args.base)
    if text is None:
        print(f"lastdb app API contract: {args.base} has no {CONTRACT}; nothing to compare")
        return 0
    if GENERATED_MARK not in text:
        print(f"lastdb app API contract: the base file at {args.base} was written by hand; "
              "this change makes it generated, so there is no generated contract to compare")
        return 0

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "base.json"
        base_path.write_text(text, encoding="utf-8")
        result = subprocess.run(
            [args.oasdiff, "breaking", str(base_path), str(args.head_file),
             "--fail-on", "WARN", "--format", "text"],
            capture_output=True, text=True, check=False,
        )
    report = (result.stdout + result.stderr).strip()
    if report:
        print(report)
    if result.returncode == 0:
        print("lastdb app API contract: additions only")
        return 0
    if args.break_approved:
        print("lastdb app API contract: breaking change approved by label lastdb-app-api-break-approved")
        return 0
    print("::error::The LastDB App API contract changed in a way that breaks installed apps. "
          "Tier 1 (/v1/* and /v1/x/*) is additions-only; an intentional break requires the "
          "label lastdb-app-api-break-approved and raising MIN_SUPPORTED_APP_API_VERSION when needed.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
