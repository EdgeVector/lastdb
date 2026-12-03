#!/usr/bin/env python3
"""Refuse unapproved breaking changes to the LastDB Disk Format manifest.

`contracts/snapshots/disk-format.manifest.json` is generated from `contracts/disk_format`
(`contracts` verifies byte-for-byte equality first via `scripts/ci/check_contracts.py`). This compares the base
revision's manifest with the candidate:
- Any removal or value change of an existing version constant, binary format descriptor,
  crypto domain, layout path, snapshot whitelist entry, collection, or KV prefix is
  classified as BREAKING.
- Inside `schemas.*` (JSON Schemas of persisted on-disk DTOs): removing a schema,
  removing a property, adding a new `required` property, tightening `type`/`enum`/
  `additionalProperties`, or changing `$ref` is classified as BREAKING. Adding an
  optional property, relaxing `required`/`additionalProperties`, or editing docstrings
  (`description`/`title`) is non-breaking.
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
SCHEMA_DOC_KEYS = frozenset({"description", "title"})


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
    req_files = set(
        ((doc.get("layout") or {}).get("snapshot_whitelist") or {}).get("required_files") or []
    )
    if len(req_files) < 5:
        errors.append("layout.snapshot_whitelist.required_files has fewer than 5 entries")
    schemas = doc.get("schemas")
    if not isinstance(schemas, dict) or len(schemas) < 30:
        errors.append("schemas section must contain the generated disk DTO JSON schemas (>= 30)")
    return errors


def _as_type_set(value) -> set[str] | None:
    if isinstance(value, str):
        return {value}
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return set(value)
    return None


def diff_schema_node(base, head, prefix: str, breaking: list[str], additive: list[str]) -> None:
    if not isinstance(base, dict) or not isinstance(head, dict):
        if base != head:
            breaking.append(f"{prefix}: changed ({base!r} -> {head!r})")
        return

    b_ref, h_ref = base.get("$ref"), head.get("$ref")
    if b_ref != h_ref:
        breaking.append(f"{prefix}.$ref: changed ({b_ref!r} -> {h_ref!r})")
        return

    b_types, h_types = _as_type_set(base.get("type")), _as_type_set(head.get("type"))
    if b_types != h_types:
        if b_types is not None and h_types is not None and b_types < h_types:
            additive.append(f"{prefix}.type: widened ({sorted(b_types)} -> {sorted(h_types)})")
        else:
            breaking.append(f"{prefix}.type: changed ({base.get('type')!r} -> {head.get('type')!r})")

    b_req, h_req = set(base.get("required") or []), set(head.get("required") or [])
    for field in sorted(h_req - b_req):
        breaking.append(f"{prefix}.required: newly required field {field!r}")
    for field in sorted(b_req - h_req):
        additive.append(f"{prefix}.required: field {field!r} no longer required")

    b_add, h_add = base.get("additionalProperties", True), head.get("additionalProperties", True)
    if b_add != h_add:
        if h_add is False and b_add is not False:
            breaking.append(f"{prefix}.additionalProperties: tightened to false")
        elif b_add is False and h_add is not False:
            additive.append(f"{prefix}.additionalProperties: relaxed from false")
        else:
            diff_schema_node(b_add, h_add, f"{prefix}.additionalProperties", breaking, additive)

    if "enum" in base or "enum" in head:
        b_enum, h_enum = base.get("enum"), head.get("enum")
        if isinstance(b_enum, list) and isinstance(h_enum, list):
            for item in b_enum:
                if item not in h_enum:
                    breaking.append(f"{prefix}.enum: removed value {item!r}")
            for item in h_enum:
                if item not in b_enum:
                    additive.append(f"{prefix}.enum: added value {item!r}")
        elif b_enum != h_enum:
            breaking.append(f"{prefix}.enum: changed ({b_enum!r} -> {h_enum!r})")

    if base.get("const") != head.get("const"):
        breaking.append(f"{prefix}.const: changed ({base.get('const')!r} -> {head.get('const')!r})")

    b_props, h_props = base.get("properties") or {}, head.get("properties") or {}
    for prop in sorted(set(b_props) | set(h_props)):
        path = f"{prefix}.properties.{prop}"
        if prop not in h_props:
            breaking.append(f"{path}: removed")
        elif prop not in b_props:
            additive.append(f"{path}: added")
        else:
            diff_schema_node(b_props[prop], h_props[prop], path, breaking, additive)

    if "items" in base or "items" in head:
        diff_schema_node(base.get("items"), head.get("items"), f"{prefix}.items", breaking, additive)

    for branch_key in ("oneOf", "anyOf", "allOf"):
        if branch_key in base or branch_key in head:
            _diff_branches(
                base.get(branch_key) or [],
                head.get(branch_key) or [],
                f"{prefix}.{branch_key}",
                branch_key == "allOf",
                breaking,
                additive,
            )

    handled = SCHEMA_DOC_KEYS | {
        "$ref", "type", "required", "additionalProperties", "enum", "const",
        "properties", "items", "oneOf", "anyOf", "allOf", "format",
    }
    for key in sorted((set(base) | set(head)) - handled):
        if base.get(key) != head.get(key):
            breaking.append(f"{prefix}.{key}: changed ({base.get(key)!r} -> {head.get(key)!r})")


def _branch_key(branch) -> tuple | None:
    if not isinstance(branch, dict):
        return None
    if "$ref" in branch:
        return ("ref", branch["$ref"])
    props = branch.get("properties")
    if isinstance(props, dict):
        for name in sorted(props):
            spec = props[name]
            if isinstance(spec, dict):
                if "const" in spec:
                    return ("tag", name, spec["const"])
                if isinstance(spec.get("enum"), list) and len(spec["enum"]) == 1:
                    return ("tag", name, spec["enum"][0])
    if isinstance(branch.get("type"), str):
        return ("type", branch["type"])
    return None


def _diff_branches(
    b_list: list, head_list: list, prefix: str, is_all_of: bool, breaking: list[str], additive: list[str]
) -> None:
    if b_list == head_list:
        return
    unmatched_h = list(range(len(head_list)))
    unmatched_b: list[int] = []
    for b_idx, b_item in enumerate(b_list):
        hit = next((h_idx for h_idx in unmatched_h if head_list[h_idx] == b_item), None)
        if hit is not None:
            unmatched_h.remove(hit)
        else:
            unmatched_b.append(b_idx)
    still_b: list[int] = []
    for b_idx in unmatched_b:
        key = _branch_key(b_list[b_idx])
        hit = next(
            (h_idx for h_idx in unmatched_h if key is not None and _branch_key(head_list[h_idx]) == key),
            None,
        )
        if hit is not None:
            unmatched_h.remove(hit)
            label = f"{prefix}[{key[-1]}]" if key else f"{prefix}[{b_idx}]"
            diff_schema_node(b_list[b_idx], head_list[hit], label, breaking, additive)
        else:
            still_b.append(b_idx)
    for b_idx in still_b:
        matched = None
        for h_idx in unmatched_h:
            probe_b, probe_a = [], []
            diff_schema_node(b_list[b_idx], head_list[h_idx], f"{prefix}[{b_idx}]", probe_b, probe_a)
            if not probe_b:
                matched = (h_idx, probe_a)
                break
        if matched is not None:
            unmatched_h.remove(matched[0])
            additive.extend(matched[1])
        else:
            breaking.append(f"{prefix}[{b_idx}]: removed or incompatibly changed branch")
    if unmatched_h:
        if is_all_of:
            breaking.append(f"{prefix}: added {len(unmatched_h)} constraint branch(es)")
        else:
            additive.append(f"{prefix}: added {len(unmatched_h)} variant branch(es)")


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
        "collections, KV prefixes, snapshot whitelist entries, and persisted DTO schemas. "
        "An intentional breaking change requires the PR label `disk-format-break-approved`."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
