#!/usr/bin/env python3
"""Supplementary OpenAPI breaking-change checks for surfaces `oasdiff breaking` skips.

`oasdiff v1.35.0` ignores:
1. Unreferenced `components.schemas.*` (modifications produce zero findings; removals
   are `INFO`-level and below `oasdiff breaking`'s `WARN` threshold).
2. Vendor extensions (`x-lastdb-*` limits, body caps, launcher env vars,
   `Error.x-lastdb-status-codes`, and `x-relay-*` limits).

This module closes both blind spots fail-closed for all OpenAPI contract gates.
"""

from __future__ import annotations

import json

from disk_schema_diff import diff_schema_node

REF_PREFIX = "#/components/schemas/"


def _collect_schema_refs(node) -> set[str]:
    refs: set[str] = set()
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str) and ref.startswith(REF_PREFIX):
            refs.add(ref[len(REF_PREFIX):])
        for val in node.values():
            refs |= _collect_schema_refs(val)
    elif isinstance(node, list):
        for item in node:
            refs |= _collect_schema_refs(item)
    return refs


def reachable_schemas(doc: dict) -> set[str]:
    """Return every `components.schemas` key transitively referenced from `paths`."""
    schemas = (doc.get("components") or {}).get("schemas") or {}
    seen: set[str] = set()
    queue = list(_collect_schema_refs(doc.get("paths") or {}))
    while queue:
        name = queue.pop()
        if name in seen or name not in schemas:
            continue
        seen.add(name)
        queue.extend(_collect_schema_refs(schemas[name]) - seen)
    return seen


def diff_unreferenced_schemas(
    base_doc: dict, head_doc: dict, *, rollback_safe: bool = False
) -> tuple[list[str], list[str]]:
    """Diff removed schemas and unreferenced `components.schemas` missed by `oasdiff`."""
    base_schemas = (base_doc.get("components") or {}).get("schemas") or {}
    head_schemas = (head_doc.get("components") or {}).get("schemas") or {}
    base_reachable = reachable_schemas(base_doc)

    breaking: list[str] = []
    additive: list[str] = []
    for name in sorted(set(base_schemas) | set(head_schemas)):
        path = f"components.schemas.{name}"
        if name not in head_schemas:
            breaking.append(f"{path}: removed")
        elif name not in base_schemas:
            additive.append(f"{path}: added")
        elif name not in base_reachable:
            diff_schema_node(
                base_schemas[name],
                head_schemas[name],
                path,
                breaking,
                additive,
                rollback_safe=rollback_safe,
            )
    return breaking, additive


def _is_num(val) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _diff_monotonic_map(
    base_map: dict, head_map: dict, prefix: str, breaking: list[str], additive: list[str]
) -> None:
    for key in sorted(set(base_map) | set(head_map)):
        path = f"{prefix}.{key}"
        if key not in head_map:
            breaking.append(f"{path}: removed")
        elif key not in base_map:
            additive.append(f"{path}: added ({head_map[key]!r})")
        else:
            b_val, h_val = base_map[key], head_map[key]
            if _is_num(b_val) and _is_num(h_val):
                if h_val < b_val:
                    breaking.append(f"{path}: lowered ({b_val!r} -> {h_val!r})")
                elif h_val > b_val:
                    additive.append(f"{path}: raised ({b_val!r} -> {h_val!r})")
            elif json.dumps(b_val, sort_keys=True) != json.dumps(h_val, sort_keys=True):
                breaking.append(f"{path}: changed ({b_val!r} -> {h_val!r})")


def _diff_append_only_collection(
    base_val, head_val, prefix: str, breaking: list[str], additive: list[str], *, doc_values: bool = False
) -> None:
    if isinstance(base_val, dict) and isinstance(head_val, dict):
        for key in sorted(set(base_val) | set(head_val)):
            path = f"{prefix}.{key}"
            if key not in head_val:
                breaking.append(f"{path}: removed")
            elif key not in base_val:
                additive.append(f"{path}: added")
            elif json.dumps(base_val[key], sort_keys=True) != json.dumps(head_val[key], sort_keys=True):
                if doc_values and isinstance(base_val[key], str) and isinstance(head_val[key], str):
                    additive.append(f"{path}: description updated")
                else:
                    breaking.append(f"{path}: changed ({base_val[key]!r} -> {head_val[key]!r})")
        return
    if isinstance(base_val, list) and isinstance(head_val, list):
        b_keys = {json.dumps(x, sort_keys=True): x for x in base_val}
        h_keys = {json.dumps(x, sort_keys=True): x for x in head_val}
        for k, item in b_keys.items():
            if k not in h_keys:
                breaking.append(f"{prefix}: removed item {item!r}")
        for k, item in h_keys.items():
            if k not in b_keys:
                additive.append(f"{prefix}: added item {item!r}")
        return
    if json.dumps(base_val, sort_keys=True) != json.dumps(head_val, sort_keys=True):
        breaking.append(f"{prefix}: changed ({base_val!r} -> {head_val!r})")


def diff_lastdb_extensions(base_doc: dict, head_doc: dict) -> tuple[list[str], list[str]]:
    """Diff root `x-lastdb-*` extensions and `Error.x-lastdb-status-codes`."""
    breaking: list[str] = []
    additive: list[str] = []
    keys = sorted({k for k in base_doc if k.startswith("x-lastdb-")} | {k for k in head_doc if k.startswith("x-lastdb-")})
    for key in keys:
        if key not in head_doc:
            breaking.append(f"{key}: removed")
        elif key not in base_doc:
            additive.append(f"{key}: added")
        else:
            b_val, h_val = base_doc[key], head_doc[key]
            if key == "x-lastdb-limits" and isinstance(b_val, dict) and isinstance(h_val, dict):
                _diff_monotonic_map(b_val, h_val, key, breaking, additive)
            elif key == "x-lastdb-app-socket-max-body-bytes" and _is_num(b_val) and _is_num(h_val):
                if h_val < b_val:
                    breaking.append(f"{key}: lowered ({b_val!r} -> {h_val!r})")
                elif h_val > b_val:
                    additive.append(f"{key}: raised ({b_val!r} -> {h_val!r})")
            elif key == "x-lastdb-min-supported-api-version" and _is_num(b_val) and _is_num(h_val):
                if h_val > b_val:
                    breaking.append(f"{key}: raised ({b_val!r} -> {h_val!r})")
                elif h_val < b_val:
                    additive.append(f"{key}: lowered ({b_val!r} -> {h_val!r})")
            elif key == "x-lastdb-launcher-environment":
                _diff_append_only_collection(b_val, h_val, key, breaking, additive, doc_values=True)
            elif json.dumps(b_val, sort_keys=True) != json.dumps(h_val, sort_keys=True):
                breaking.append(f"{key}: changed ({b_val!r} -> {h_val!r})")

    b_err = ((base_doc.get("components") or {}).get("schemas") or {}).get("Error") or {}
    h_err = ((head_doc.get("components") or {}).get("schemas") or {}).get("Error") or {}
    if "x-lastdb-status-codes" in b_err or "x-lastdb-status-codes" in h_err:
        if "x-lastdb-status-codes" not in h_err:
            breaking.append("components.schemas.Error.x-lastdb-status-codes: removed")
        elif "x-lastdb-status-codes" not in b_err:
            additive.append("components.schemas.Error.x-lastdb-status-codes: added")
        else:
            _diff_append_only_collection(
                b_err["x-lastdb-status-codes"],
                h_err["x-lastdb-status-codes"],
                "components.schemas.Error.x-lastdb-status-codes",
                breaking,
                additive,
            )
    return breaking, additive


def diff_relay_extensions(base_doc: dict, head_doc: dict) -> tuple[list[str], list[str]]:
    """Diff root `x-relay-*` extensions (fail-closed; `x-relay-limits` is monotonic)."""
    breaking: list[str] = []
    additive: list[str] = []
    keys = sorted(
        {k for k in base_doc if k.startswith("x-relay-")}
        | {k for k in head_doc if k.startswith("x-relay-")}
    )
    for key in keys:
        if key not in head_doc:
            breaking.append(f"{key}: removed")
        elif key not in base_doc:
            additive.append(f"{key}: added")
        else:
            b_val, h_val = base_doc[key], head_doc[key]
            if key == "x-relay-limits" and isinstance(b_val, dict) and isinstance(h_val, dict):
                _diff_monotonic_map(b_val, h_val, key, breaking, additive)
            elif json.dumps(b_val, sort_keys=True) != json.dumps(h_val, sort_keys=True):
                breaking.append(f"{key}: changed ({b_val!r} -> {h_val!r})")
    return breaking, additive
