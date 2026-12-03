#!/usr/bin/env python3
"""JSON Schema compatibility differ for `contracts/snapshots/disk-format.manifest.json`.

Enforces full (backward + rollback-safe) compatibility for format-16 disk DTOs:
- Narrowing or changing `type`, `format` (e.g. `uint64` -> `uint32`), `$ref`,
  `const`, `enum`, `minimum`/`maximum`, `required`, or `additionalProperties`
  is classified as BREAKING.
- Adding a property to a schema whose base already sets
  `additionalProperties: false` (`#[serde(deny_unknown_fields)]`) is classified
  as BREAKING because rolled-back format-16 builds refuse unknown fields.
- Adding `oneOf`/`anyOf` to a previously unconstrained node is BREAKING.
- Recursive diffing covers `properties`, `items`, `prefixItems`, `$defs`,
  `definitions`, `oneOf`, `anyOf`, and `allOf`. Docstring edits
  (`description`, `title`) are non-breaking.
"""

from __future__ import annotations

import json

SCHEMA_DOC_KEYS = frozenset({"description", "title"})


def _canon(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _same_json(a, b) -> bool:
    return type(a) is type(b) and _canon(a) == _canon(b)


def _is_num(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _as_type_set(value) -> set[str] | None:
    if isinstance(value, str):
        return {value}
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return set(value)
    return None


def _diff_numeric_bounds(
    base: dict, head: dict, prefix: str, breaking: list[str], additive: list[str], *, rollback_safe: bool
) -> None:
    for bound, tighter in (("minimum", lambda b, h: h > b), ("maximum", lambda b, h: h < b)):
        b_has, h_has = bound in base, bound in head
        if not b_has and not h_has:
            continue
        if not b_has and h_has:
            breaking.append(f"{prefix}.{bound}: added bound {head[bound]!r}")
        elif b_has and not h_has:
            msg = f"{prefix}.{bound}: removed bound {base[bound]!r}"
            (breaking if rollback_safe else additive).append(msg)
        elif not _same_json(base[bound], head[bound]):
            b_val, h_val = base[bound], head[bound]
            if _is_num(b_val) and _is_num(h_val) and not tighter(b_val, h_val):
                msg = f"{prefix}.{bound}: widened ({b_val!r} -> {h_val!r})"
                (breaking if rollback_safe else additive).append(msg)
            else:
                breaking.append(f"{prefix}.{bound}: tightened ({b_val!r} -> {h_val!r})")


def _diff_additional_props(
    base: dict, head: dict, prefix: str, breaking: list[str], additive: list[str], *, rollback_safe: bool
) -> None:
    b_add = base.get("additionalProperties", True)
    h_add = head.get("additionalProperties", True)
    if _same_json(b_add, h_add):
        return
    if h_add is False and b_add is not False:
        breaking.append(f"{prefix}.additionalProperties: tightened to false")
    elif b_add is False and h_add is not False:
        additive.append(f"{prefix}.additionalProperties: relaxed from false")
    elif b_add is True and isinstance(h_add, dict):
        breaking.append(f"{prefix}.additionalProperties: tightened from open to schema")
    elif isinstance(b_add, dict) and h_add is True:
        additive.append(f"{prefix}.additionalProperties: relaxed from schema to open")
    else:
        diff_schema_node(
            b_add, h_add, f"{prefix}.additionalProperties", breaking, additive, rollback_safe=rollback_safe
        )


def _diff_properties(
    base: dict, head: dict, prefix: str, breaking: list[str], additive: list[str], *, rollback_safe: bool
) -> None:
    b_props = base.get("properties") or {}
    h_props = head.get("properties") or {}
    b_add = base.get("additionalProperties", True)
    for prop in sorted(set(b_props) | set(h_props)):
        path = f"{prefix}.properties.{prop}"
        if prop not in h_props:
            breaking.append(f"{path}: removed")
        elif prop not in b_props:
            if b_add is False:
                breaking.append(
                    f"{path}: added to additionalProperties=false schema "
                    "(breaks rollback on older readers)"
                )
            elif isinstance(b_add, dict):
                probe_b: list[str] = []
                diff_schema_node(b_add, h_props[prop], path, probe_b, [], rollback_safe=rollback_safe)
                if probe_b:
                    breaking.append(f"{path}: added property incompatible with base additionalProperties")
                else:
                    additive.append(f"{path}: added")
            else:
                additive.append(f"{path}: added")
        else:
            diff_schema_node(b_props[prop], h_props[prop], path, breaking, additive, rollback_safe=rollback_safe)


def _diff_prefix_items(
    base: dict, head: dict, prefix: str, breaking: list[str], additive: list[str], *, rollback_safe: bool
) -> None:
    if "prefixItems" not in base and "prefixItems" not in head:
        return
    b_list, h_list = base.get("prefixItems"), head.get("prefixItems")
    if not isinstance(b_list, list) or not isinstance(h_list, list):
        breaking.append(f"{prefix}.prefixItems: changed ({b_list!r} -> {h_list!r})")
        return
    if len(b_list) != len(h_list):
        breaking.append(f"{prefix}.prefixItems: tuple arity changed ({len(b_list)} -> {len(h_list)})")
        return
    for idx, (b_item, h_item) in enumerate(zip(b_list, h_list)):
        diff_schema_node(
            b_item, h_item, f"{prefix}.prefixItems[{idx}]", breaking, additive, rollback_safe=rollback_safe
        )


def _diff_nested_defs(
    base: dict, head: dict, prefix: str, breaking: list[str], additive: list[str], *, rollback_safe: bool
) -> None:
    for defs_key in ("$defs", "definitions"):
        if defs_key not in base and defs_key not in head:
            continue
        b_defs, h_defs = base.get(defs_key) or {}, head.get(defs_key) or {}
        if not isinstance(b_defs, dict) or not isinstance(h_defs, dict):
            breaking.append(f"{prefix}.{defs_key}: changed type")
            continue
        for name in sorted(set(b_defs) | set(h_defs)):
            path = f"{prefix}.{defs_key}.{name}"
            if name not in h_defs:
                breaking.append(f"{path}: removed")
            elif name not in b_defs:
                additive.append(f"{path}: added")
            else:
                diff_schema_node(
                    b_defs[name], h_defs[name], path, breaking, additive, rollback_safe=rollback_safe
                )


def _fmt_field(obj: dict, key: str) -> str:
    return repr(obj[key]) if key in obj else "<absent>"


def diff_schema_node(
    base,
    head,
    prefix: str,
    breaking: list[str],
    additive: list[str],
    *,
    rollback_safe: bool = True,
) -> None:
    if not isinstance(base, dict) or not isinstance(head, dict):
        if not _same_json(base, head):
            breaking.append(f"{prefix}: changed ({base!r} -> {head!r})")
        return

    if ("$ref" in base or "$ref" in head) and base.get("$ref") != head.get("$ref"):
        breaking.append(f"{prefix}.$ref: changed ({_fmt_field(base, '$ref')} -> {_fmt_field(head, '$ref')})")
        return

    b_types, h_types = _as_type_set(base.get("type")), _as_type_set(head.get("type"))
    if b_types != h_types:
        if not rollback_safe and b_types is not None and h_types is not None and b_types < h_types:
            additive.append(f"{prefix}.type: widened ({sorted(b_types)} -> {sorted(h_types)})")
        else:
            breaking.append(f"{prefix}.type: changed ({_fmt_field(base, 'type')} -> {_fmt_field(head, 'type')})")

    if ("format" in base or "format" in head) and base.get("format") != head.get("format"):
        breaking.append(f"{prefix}.format: changed ({_fmt_field(base, 'format')} -> {_fmt_field(head, 'format')})")

    b_req, h_req = set(base.get("required") or []), set(head.get("required") or [])
    for field in sorted(h_req - b_req):
        breaking.append(f"{prefix}.required: newly required field {field!r}")
    for field in sorted(b_req - h_req):
        if rollback_safe:
            breaking.append(f"{prefix}.required: removed required field {field!r} (breaks rollback on older readers)")
        else:
            additive.append(f"{prefix}.required: field {field!r} no longer required")

    _diff_additional_props(base, head, prefix, breaking, additive, rollback_safe=rollback_safe)
    _diff_numeric_bounds(base, head, prefix, breaking, additive, rollback_safe=rollback_safe)

    if "enum" in base or "enum" in head:
        b_enum, h_enum = base.get("enum"), head.get("enum")
        if isinstance(b_enum, list) and isinstance(h_enum, list):
            b_keys = {_canon(x): x for x in b_enum}
            h_keys = {_canon(x): x for x in h_enum}
            for k, item in b_keys.items():
                if k not in h_keys:
                    breaking.append(f"{prefix}.enum: removed value {item!r}")
            for k, item in h_keys.items():
                if k not in b_keys:
                    msg = f"{prefix}.enum: added value {item!r}"
                    (breaking if rollback_safe else additive).append(msg)
        elif not _same_json(b_enum, h_enum):
            breaking.append(f"{prefix}.enum: changed ({_fmt_field(base, 'enum')} -> {_fmt_field(head, 'enum')})")

    if ("const" in base) != ("const" in head) or not _same_json(base.get("const"), head.get("const")):
        breaking.append(f"{prefix}.const: changed ({_fmt_field(base, 'const')} -> {_fmt_field(head, 'const')})")

    _diff_properties(base, head, prefix, breaking, additive, rollback_safe=rollback_safe)
    if "items" in base or "items" in head:
        diff_schema_node(
            base.get("items"), head.get("items"), f"{prefix}.items", breaking, additive, rollback_safe=rollback_safe
        )
    _diff_prefix_items(base, head, prefix, breaking, additive, rollback_safe=rollback_safe)
    _diff_nested_defs(base, head, prefix, breaking, additive, rollback_safe=rollback_safe)

    for branch_key in ("oneOf", "anyOf", "allOf"):
        if branch_key not in base and branch_key not in head:
            continue
        if branch_key not in base and branch_key in head:
            breaking.append(f"{prefix}.{branch_key}: added restriction to previously unconstrained node")
            continue
        if branch_key in base and branch_key not in head:
            if branch_key == "allOf" and not rollback_safe:
                additive.append(f"{prefix}.allOf: removed conjunction constraint")
            else:
                breaking.append(f"{prefix}.{branch_key}: removed variant union")
            continue
        _diff_branches(
            base[branch_key], head[branch_key], f"{prefix}.{branch_key}",
            branch_key == "allOf", breaking, additive, rollback_safe=rollback_safe,
        )

    handled = SCHEMA_DOC_KEYS | {
        "$ref", "type", "format", "required", "additionalProperties", "minimum", "maximum",
        "enum", "const", "properties", "items", "prefixItems", "$defs", "definitions",
        "oneOf", "anyOf", "allOf",
    }
    for key in sorted((set(base) | set(head)) - handled):
        if (key in base) != (key in head) or not _same_json(base.get(key), head.get(key)):
            breaking.append(f"{prefix}.{key}: changed ({_fmt_field(base, key)} -> {_fmt_field(head, key)})")


def _branch_key(branch) -> tuple | None:
    if not isinstance(branch, dict):
        return None
    if "$ref" in branch:
        return ("ref", str(branch["$ref"]))
    if "const" in branch:
        return ("const", _canon(branch["const"]))
    if isinstance(branch.get("enum"), list) and len(branch["enum"]) == 1:
        return ("const", _canon(branch["enum"][0]))
    props = branch.get("properties")
    if isinstance(props, dict):
        for name in sorted(props):
            spec = props[name]
            if isinstance(spec, dict):
                if "const" in spec:
                    return ("tag", name, _canon(spec["const"]))
                if isinstance(spec.get("enum"), list) and len(spec["enum"]) == 1:
                    return ("tag", name, _canon(spec["enum"][0]))
    if isinstance(branch.get("type"), str):
        return ("type", branch["type"])
    return None


def _unique_keys(items: list, indices: list[int]) -> dict[int, tuple]:
    raw = {idx: _branch_key(items[idx]) for idx in indices}
    counts: dict[tuple, int] = {}
    for key in raw.values():
        if key is not None:
            counts[key] = counts.get(key, 0) + 1
    return {idx: key for idx, key in raw.items() if key is not None and counts[key] == 1}


def _diff_branches(
    b_list: list,
    head_list: list,
    prefix: str,
    is_all_of: bool,
    breaking: list[str],
    additive: list[str],
    *,
    rollback_safe: bool,
) -> None:
    if not isinstance(b_list, list) or not isinstance(head_list, list):
        breaking.append(f"{prefix}: changed ({b_list!r} -> {head_list!r})")
        return
    if _same_json(b_list, head_list):
        return
    unmatched_h = list(range(len(head_list)))
    unmatched_b: list[int] = []
    for b_idx, b_item in enumerate(b_list):
        hit = next((h_idx for h_idx in unmatched_h if _same_json(head_list[h_idx], b_item)), None)
        if hit is not None:
            unmatched_h.remove(hit)
        else:
            unmatched_b.append(b_idx)

    b_keys = _unique_keys(b_list, unmatched_b)
    h_keys = _unique_keys(head_list, unmatched_h)
    h_by_key = {key: idx for idx, key in h_keys.items()}
    still_b: list[int] = []
    for b_idx in unmatched_b:
        key = b_keys.get(b_idx)
        hit = h_by_key.get(key) if key is not None else None
        if hit is not None and hit in unmatched_h:
            unmatched_h.remove(hit)
            diff_schema_node(
                b_list[b_idx], head_list[hit], f"{prefix}[{key[-1]}]", breaking, additive, rollback_safe=rollback_safe
            )
        else:
            still_b.append(b_idx)

    for b_idx in still_b:
        matched = None
        for h_idx in unmatched_h:
            probe_b: list[str] = []
            probe_a: list[str] = []
            diff_schema_node(
                b_list[b_idx], head_list[h_idx], f"{prefix}[{b_idx}]", probe_b, probe_a, rollback_safe=rollback_safe
            )
            if not probe_b:
                matched = (h_idx, probe_a)
                break
        if matched is not None:
            unmatched_h.remove(matched[0])
            additive.extend(matched[1])
        elif is_all_of and not rollback_safe:
            additive.append(f"{prefix}[{b_idx}]: removed conjunction branch")
        else:
            breaking.append(f"{prefix}[{b_idx}]: removed or incompatibly changed branch")

    if unmatched_h:
        if is_all_of or rollback_safe:
            breaking.append(f"{prefix}: added {len(unmatched_h)} branch(es)")
        else:
            additive.append(f"{prefix}: added {len(unmatched_h)} variant branch(es)")
