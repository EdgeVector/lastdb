#!/usr/bin/env python3
"""Refuse unapproved breaking changes to the LastDB Disk Format manifest.

`contracts/snapshots/disk-format.manifest.json` is generated from `contracts/disk_format`
(`contracts` verifies byte-for-byte equality first via `scripts/ci/check_contracts.py`).
Compares the base revision's manifest with the candidate:
- Any removal or value change of an existing version constant, binary format descriptor,
  crypto domain, layout path, snapshot whitelist entry, collection, or KV prefix is BREAKING.
- Adding a new entry to `required_files`, `retired_paths`, or `retired_prefixes` is also
  BREAKING because it refuses existing snapshots or homes.
- Inside `schemas.*`, delegates to `disk_schema_diff.diff_schema_node` (backward + rollback
  compatibility across format-16 persisted DTO schemas).
- Intentional breaking disk-format changes require the PR label `disk-format-break-approved`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from contracts_lib import ensure_base_commit, git_show_base
from disk_schema_diff import diff_schema_node

MANIFEST = "contracts/snapshots/disk-format.manifest.json"
GENERATED_MARK = "Generated from the disk_format crate"
BREAKING_ON_ADD_LISTS = frozenset({
    "layout.snapshot_whitelist.required_files",
    "layout.snapshot_whitelist.excluded_paths",
    "layout.snapshot_whitelist.pieces",
    "layout.snapshot_whitelist.run_roots",
    "layout.retired_paths",
    "kv.prefixes.metadata.retired_prefixes",
    "kv.prefixes.records.retired_prefixes",
    "kv.collections.disk_run",
    "kv.collections.disk_cas",
    "kv.collections.disk_run_legacy_cleared",
})


def base_manifest(base: str) -> dict | None:
    raw = git_show_base(base, MANIFEST)
    if raw is None:
        return None
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"base {MANIFEST} at {base} is invalid JSON: {exc}") from exc
    if not isinstance(doc, dict) or GENERATED_MARK not in str(doc.get("generated_by", "")):
        return None
    return doc


def sanity_check(doc: dict) -> list[str]:
    errors: list[str] = []
    if GENERATED_MARK not in str(doc.get("generated_by", "")):
        errors.append("generated_by is missing the disk_format crate marker")
    versions = doc.get("versions") or {}
    home_format = versions.get("home_format")
    node_utf8 = (versions.get("record_node_bytes") or {}).get("utf8", "")
    if not isinstance(home_format, int) or not node_utf8.startswith(f"format={home_format}\n"):
        errors.append(
            f"record_node_bytes ({node_utf8!r}) does not match home_format ({home_format!r})"
        )
    req_files = set(
        ((doc.get("layout") or {}).get("snapshot_whitelist") or {}).get("required_files") or []
    )
    if len(req_files) < 5:
        errors.append("layout.snapshot_whitelist.required_files has fewer than 5 entries")
    schemas = doc.get("schemas")
    if not isinstance(schemas, dict) or len(schemas) < 30:
        errors.append("schemas section must contain the generated disk DTO JSON schemas (>= 30)")
    return errors


def diff_schemas(base: dict, head: dict, breaking: list[str], additive: list[str]) -> None:
    for name in sorted(set(base) | set(head)):
        path = f"schemas.{name}"
        if name not in head:
            breaking.append(f"{path}: removed")
        elif name not in base:
            additive.append(f"{path}: added")
        else:
            diff_schema_node(base[name], head[name], path, breaking, additive)


def diff_trees(base, head, prefix: str, breaking: list[str], additive: list[str]) -> None:
    if prefix == "generated_by":
        return
    if type(base) is not type(head):
        breaking.append(f"{prefix}: type changed ({type(base).__name__} -> {type(head).__name__})")
        return
    if isinstance(base, dict):
        for key in sorted(set(base) | set(head)):
            path = f"{prefix}.{key}" if prefix else key
            if key not in head:
                breaking.append(f"{path}: removed")
            elif key not in base:
                additive.append(f"{path}: added")
            elif path == "schemas" and isinstance(base[key], dict) and isinstance(head[key], dict):
                diff_schemas(base[key], head[key], breaking, additive)
            else:
                diff_trees(base[key], head[key], path, breaking, additive)
    elif isinstance(base, list):
        b_keys = {json.dumps(item, sort_keys=True): item for item in base}
        h_keys = {json.dumps(item, sort_keys=True): item for item in head}
        for key, item in b_keys.items():
            if key not in h_keys:
                breaking.append(f"{prefix}: removed item {item!r}")
        for key, item in h_keys.items():
            if key not in b_keys:
                if prefix in BREAKING_ON_ADD_LISTS:
                    breaking.append(f"{prefix}: added refusal/required item {item!r}")
                else:
                    additive.append(f"{prefix}: added item {item!r}")
    elif base != head:
        breaking.append(f"{prefix}: changed ({base!r} -> {head!r})")


def format_details(breaking: list[str], additive: list[str], approved: bool) -> str:
    if not breaking and not additive:
        return ""
    lines = ["### Disk Format Contract Changes", ""]
    if breaking:
        label_note = " (approved via `disk-format-break-approved`)" if approved else " (BLOCKED)"
        lines.append(f"**Breaking{label_note}:**")
        lines.extend(f"- `{item}`" for item in breaking)
    if additive:
        if breaking:
            lines.append("")
        lines.append("**Additive:**")
        lines.extend(f"- `{item}`" for item in additive)
    return "\n".join(lines) + "\n"


def write_details(text: str, details_file: Path | None) -> None:
    if not text:
        return
    target = details_file or (Path(os.environ["GITHUB_STEP_SUMMARY"]) if os.environ.get("GITHUB_STEP_SUMMARY") else None)
    if target is not None:
        with target.open("a", encoding="utf-8") as out:
            out.write("\n" + text)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated manifest JSON")
    parser.add_argument("--break-approved", action="store_true",
                        help="the pull request carries disk-format-break-approved")
    parser.add_argument("--details-file", type=Path, default=None,
                        help="optional markdown file to append details instead of GITHUB_STEP_SUMMARY")
    args = parser.parse_args()

    if not args.head_file.is_file():
        print(f"::error::disk format contract: missing generated manifest {args.head_file}")
        return 1
    head = json.loads(args.head_file.read_text(encoding="utf-8"))
    errors = sanity_check(head)
    if errors:
        for err in errors:
            print(f"::error::disk format contract: {err}")
        return 1

    try:
        has_base = ensure_base_commit(args.base)
        base = base_manifest(args.base) if has_base else None
    except RuntimeError as exc:
        print(f"::error::disk format contract: {exc}")
        return 1

    if not has_base:
        print("disk format contract: no base commit; nothing to compare")
        return 0
    if base is None:
        print(f"disk format contract: {args.base} has no generated {MANIFEST}; first baseline")
        return 0

    breaking: list[str] = []
    additive: list[str] = []
    diff_trees(base, head, "", breaking, additive)
    write_details(format_details(breaking, additive, args.break_approved), args.details_file)

    if additive:
        print(f"disk format contract: {len(additive)} additive change(s):")
        for item in additive:
            print(f"  + {item}")
    if not breaking:
        print("disk format contract: no breaking changes")
        return 0

    print(f"disk format contract: {len(breaking)} breaking change(s):")
    for item in breaking:
        print(f"  ! {item}")
    if args.break_approved:
        print("disk format contract: breaking change approved by label disk-format-break-approved")
        return 0
    print(
        "::error::The LastDB disk format contract changed in a breaking way. "
        "Existing homes on disk rely on these versions, binary headers, crypto domains, "
        "collections, KV prefixes, snapshot whitelist entries, and persisted DTO schemas. "
        "An intentional breaking change requires the PR label `disk-format-break-approved`."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
