#!/usr/bin/env python3
"""Check LastDB Unix-socket OpenAPI contracts (Tier 1 App API + Tier 2 Owner API).

- Tier 1 (`contracts/snapshots/lastdb-app-api.openapi.json`): additions-only under `/v1/*`
  and `/v1/x/*` via pinned `oasdiff breaking` (ERR/WARN). An intentional reviewed break
  requires the PR label `lastdb-app-api-break-approved`.
- Tier 2 (`contracts/snapshots/lastdb-owner-api.openapi.json`): version parity against
  `lastdb-api-surface.json`, route coverage of all non-`/v1/*` routes and `ops/scan.rs`
  labels, blocking `oasdiff breaking` (override label `lastdb-owner-api-break-approved`),
  and fail-closed `oasdiff changelog` reporting.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
from pathlib import Path

from contracts_lib import (
    ensure_base_commit,
    git_show_base,
    run_oasdiff_breaking,
    run_oasdiff_changelog,
)
from openapi_extra_checks import diff_lastdb_extensions, diff_unreferenced_schemas

APP_CONTRACT = "contracts/snapshots/lastdb-app-api.openapi.json"
OWNER_CONTRACT = "contracts/snapshots/lastdb-owner-api.openapi.json"
SURFACE = "contracts/snapshots/lastdb-api-surface.json"
OPS_SCAN = "lastdb_node/src/host/ops/scan.rs"
GENERATED_MARK = "Generated from the lastdb_api crate"


def load_surface() -> tuple[dict | None, str | None]:
    path = Path(SURFACE)
    if not path.is_file():
        return None, f"{SURFACE} is missing"
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except json.JSONDecodeError as exc:
        return None, f"{SURFACE} is not valid JSON: {exc}"


def check_surface_version(surface: dict, head_path: Path, label: str) -> str | None:
    if not head_path.is_file():
        return f"{label}: missing generated file {head_path}"
    head = json.loads(head_path.read_text(encoding="utf-8"))
    desc = str((head.get("info") or {}).get("description", ""))
    if GENERATED_MARK not in desc:
        return f"{label}: info.description is missing crate marker ({GENERATED_MARK!r})"
    want = str(surface["api_version"])
    got = str((head.get("info") or {}).get("version", ""))
    if got != want:
        return f"{label}: info.version is {got!r}; {SURFACE} api_version is {want!r}"
    return None


def check_owner_coverage(surface: dict, owner_head: Path, app_head: Path) -> list[str]:
    if not owner_head.is_file() or not app_head.is_file():
        return ["cannot verify route coverage without generated app and owner OpenAPI files"]
    owner_spec = json.loads(owner_head.read_text(encoding="utf-8"))
    app_spec = json.loads(app_head.read_text(encoding="utf-8"))
    owner_paths = set(owner_spec.get("paths") or {})
    app_paths = set(app_spec.get("paths") or {})
    errors: list[str] = []

    expected_surface = {
        f"{r}/{{name}}" if r in ("/api/schema", "/api/databases/{database}/schema") else r
        for r in surface["routes"]
        if not r.startswith("/v1/")
    }
    missing_surface = sorted(expected_surface - owner_paths)
    if missing_surface:
        errors.append(f"owner OpenAPI omits served routes: {', '.join(missing_surface)}")

    scan_text = Path(OPS_SCAN).read_text(encoding="utf-8")
    known_labels = set(re.findall(r'"(/(?:health|api|v1)[^"]*)"', scan_text))
    missing_scan = [
        path for path in sorted(owner_paths | app_paths)
        if path.replace("{name}", "{schema}") not in known_labels
    ]
    if missing_scan:
        errors.append(f"{OPS_SCAN} omits route label(s): {', '.join(missing_scan)}")
    return errors


def _append_detail(section: str, details_file: Path | None) -> None:
    if not section:
        return
    target = details_file or (
        Path(os.environ["GITHUB_STEP_SUMMARY"]) if os.environ.get("GITHUB_STEP_SUMMARY") else None
    )
    if target is not None:
        with target.open("a", encoding="utf-8") as out:
            out.write("\n" + section)


def check_openapi_breaking(
    *,
    label: str,
    rel_path: str,
    base: str,
    head_file: Path,
    oasdiff: str,
    approved: bool,
    approval_label: str,
    guidance: str,
) -> tuple[bool, str]:
    if not head_file.is_file():
        print(f"::error::{label}: missing generated file {head_file}")
        return False, "missing file"
    head_text = head_file.read_text(encoding="utf-8")
    if GENERATED_MARK not in head_text:
        print(f"::error::{label}: generated file is missing crate marker ({GENERATED_MARK!r})")
        return False, "missing marker"
    text = git_show_base(base, rel_path)
    if text is None or GENERATED_MARK not in text:
        print(f"{label}: {base} has no generated {rel_path}; first baseline")
        return True, "first baseline"

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "base.json"
        base_path.write_text(text, encoding="utf-8")
        tool_ok, flagged, report = run_oasdiff_breaking(oasdiff, base_path, head_file)
    if report:
        print(report)
    if not tool_ok:
        print(f"::error::{label}: {report}")
        return False, "oasdiff error"

    base_doc, head_doc = json.loads(text), json.loads(head_text)
    extra_b, _ = diff_unreferenced_schemas(base_doc, head_doc, rollback_safe=False)
    ext_b, _ = diff_lastdb_extensions(base_doc, head_doc)
    extra_breaking = extra_b + ext_b
    for item in extra_breaking:
        print(f"error [contract-extra]: {item}")

    if not flagged and not extra_breaking:
        print(f"{label}: no breaking changes")
        return True, "compatible"
    if approved:
        print(f"{label}: breaking change approved by label {approval_label}")
        return True, f"approved ({approval_label})"
    print(f"::error::{guidance}")
    return False, "breaking change"


def report_owner_changelog(
    base: str, owner_head: Path, oasdiff: str, details_file: Path | None
) -> tuple[bool, str]:
    text = git_show_base(base, OWNER_CONTRACT)
    if text is None or GENERATED_MARK not in text:
        return True, ""
    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "owner-base.json"
        base_path.write_text(text, encoding="utf-8")
        tool_ok, report = run_oasdiff_changelog(oasdiff, base_path, owner_head)
    if not tool_ok:
        print(f"::error::lastdb owner API contract: {report}")
        return False, ""
    if report:
        print("lastdb owner API contract changelog (Tier 2):")
        print(report)
        _append_detail(
            f"### Tier 2 Owner Socket API Changes\n\n```text\n{report}\n```\n",
            details_file,
        )
        return True, report
    print("lastdb owner API contract: no changes against base")
    return True, ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated App API contract")
    parser.add_argument("--owner-head-file", type=Path, help="generated Owner API contract")
    parser.add_argument("--oasdiff", required=True, help="path to the pinned oasdiff binary")
    parser.add_argument("--break-approved", action="store_true",
                        help="the pull request carries lastdb-app-api-break-approved")
    parser.add_argument("--owner-break-approved", action="store_true",
                        help="the pull request carries lastdb-owner-api-break-approved")
    parser.add_argument("--status-json", type=Path, default=None,
                        help="optional JSON path to write independent app/owner pass/fail states")
    parser.add_argument("--details-file", type=Path, default=None,
                        help="optional markdown path to append changelog details")
    args = parser.parse_args()

    app_ok, owner_ok = True, True
    surface, surface_err = load_surface()
    if surface_err is not None or surface is None:
        print(f"::error::lastdb API contract: {surface_err}")
        app_ok = owner_ok = False
    else:
        if err := check_surface_version(surface, args.head_file, "lastdb app API contract"):
            print(f"::error::{err}")
            app_ok = False
        if args.owner_head_file:
            if err := check_surface_version(surface, args.owner_head_file, "lastdb owner API contract"):
                print(f"::error::{err}")
                owner_ok = False
            for err in check_owner_coverage(surface, args.owner_head_file, args.head_file):
                print(f"::error::lastdb owner API contract: {err}")
                owner_ok = False

    try:
        has_base = ensure_base_commit(args.base)
    except RuntimeError as exc:
        print(f"::error::lastdb API contract: {exc}")
        app_ok = owner_ok = False
        has_base = False

    if has_base:
        tier1_ok, _ = check_openapi_breaking(
            label="lastdb app API contract",
            rel_path=APP_CONTRACT,
            base=args.base,
            head_file=args.head_file,
            oasdiff=args.oasdiff,
            approved=args.break_approved,
            approval_label="lastdb-app-api-break-approved",
            guidance=(
                "The LastDB App API contract changed in a way that breaks installed apps. "
                "Tier 1 (/v1/* and /v1/x/*) is additions-only; an intentional break requires the "
                "label lastdb-app-api-break-approved and raising MIN_SUPPORTED_APP_API_VERSION when needed."
            ),
        )
        app_ok = app_ok and tier1_ok
        if args.owner_head_file:
            tier2_ok, _ = check_openapi_breaking(
                label="lastdb owner API contract",
                rel_path=OWNER_CONTRACT,
                base=args.base,
                head_file=args.owner_head_file,
                oasdiff=args.oasdiff,
                approved=args.owner_break_approved,
                approval_label="lastdb-owner-api-break-approved",
                guidance=(
                    "The LastDB Owner Socket API (Tier 2) changed in a breaking way. "
                    "CLI and daemon briefly run skewed across upgrades; prefer expand-and-contract, "
                    "or apply label lastdb-owner-api-break-approved and bump MIN_SUPPORTED_API_VERSION when breaking older CLIs."
                ),
            )
            cl_ok, _ = report_owner_changelog(args.base, args.owner_head_file, args.oasdiff, args.details_file)
            owner_ok = owner_ok and tier2_ok and cl_ok

    if args.status_json is not None:
        args.status_json.write_text(
            json.dumps({"app_ok": app_ok, "owner_ok": owner_ok}), encoding="utf-8"
        )
    return 0 if (app_ok and owner_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
