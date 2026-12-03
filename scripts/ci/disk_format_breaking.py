#!/usr/bin/env python3
"""Refuse unapproved breaking changes to the LastDB Disk Format manifest.

`contracts/snapshots/disk-format.manifest.json` is generated from `contracts/disk_format`
(`disk_format_contract` verifies byte-for-byte equality first). This compares the base
revision's manifest with the candidate:
- Any removal or value change of an existing version constant, binary format descriptor,
  crypto domain, layout path, snapshot whitelist entry, collection, or KV prefix is
  classified as BREAKING.
- Purely additive keys or appended list items are allowed without a label.
- Intentional breaking disk-format changes require the PR label
  `disk-format-break-approved`.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

MANIFEST = "contracts/snapshots/disk-format.manifest.json"
GENERATED_MARK = "Generated from the disk_format crate"


def base_manifest(base: str) -> dict | None:
    shown = subprocess.run(
        ["git", "show", f"{base}:{MANIFEST}"], capture_output=True, text=True, check=False
    )
    if shown.returncode != 0:
        return None
    try:
        doc = json.loads(shown.stdout)
    except json.JSONDecodeError:
        return None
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
    req_files = set(((doc.get("layout") or {}).get("snapshot_whitelist") or {}).get("required_files") or [])
    if len(req_files) < 5:
        errors.append("layout.snapshot_whitelist.required_files has fewer than 5 entries")
    return errors


def diff_trees(base, head, prefix: str, breaking: list[str], additive: list[str]) -> None:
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
            else:
                diff_trees(base[key], head[key], path, breaking, additive)
    elif isinstance(base, list):
        removed = [item for item in base if item not in head]
        added = [item for item in head if item not in base]
        for item in removed:
            breaking.append(f"{prefix}: removed item {item!r}")
        for item in added:
            additive.append(f"{prefix}: added item {item!r}")
    elif base != head:
        breaking.append(f"{prefix}: changed ({base!r} -> {head!r})")


def write_summary(breaking: list[str], additive: list[str], approved: bool) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file or (not breaking and not additive):
        return
    with Path(summary_file).open("a", encoding="utf-8") as out:
        out.write("\n### Disk Format Contract Changes\n\n")
        if breaking:
            label_note = " (approved via `disk-format-break-approved`)" if approved else " (BLOCKED)"
            out.write(f"**Breaking{label_note}:**\n")
            for item in breaking:
                out.write(f"- `{item}`\n")
        if additive:
            out.write("\n**Additive:**\n")
            for item in additive:
                out.write(f"- `{item}`\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated manifest JSON")
    parser.add_argument(
        "--break-approved",
        action="store_true",
        help="the pull request carries disk-format-break-approved",
    )
    args = parser.parse_args()

    head = json.loads(args.head_file.read_text(encoding="utf-8"))
    errors = sanity_check(head)
    if errors:
        for err in errors:
            print(f"::error::disk format contract: {err}")
        return 1

    if not args.base or set(args.base) == {"0"}:
        print("disk format contract: no base commit; nothing to compare")
        return 0
    base = base_manifest(args.base)
    if base is None:
        print(f"disk format contract: {args.base} has no generated {MANIFEST}; first baseline")
        return 0

    breaking: list[str] = []
    additive: list[str] = []
    diff_trees(base, head, "", breaking, additive)
    write_summary(breaking, additive, args.break_approved)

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
        "collections, KV prefixes, and snapshot whitelist entries. "
        "An intentional breaking change requires the PR label `disk-format-break-approved`."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
