#!/usr/bin/env python3
"""Generate and check Rust wire constants and databases DTOs for `lastdb_app_client`.

Reads `contracts/snapshots/lastdb-app-api.openapi.json` and emits
`lastdb_app_client/src/contract.rs` so `lastdb_app_client` stays locked to the
canonical App API contract with zero workspace path dependencies (preserving
`cargo package --registry crates-io`).
"""

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC_PATH = "contracts/snapshots/lastdb-app-api.openapi.json"
OUT_PATH = "lastdb_app_client/src/contract.rs"

HEADER = (
    "// GENERATED from contracts/snapshots/lastdb-app-api.openapi.json by scripts/lints/app_client_types.py. Do not edit.\n"
    "// Regenerate: python3 scripts/lints/app_client_types.py --write\n"
    "// lint:file-size-ok generated from contracts/snapshots/lastdb-app-api.openapi.json; mirrors databases & limits contract\n"
    "\n"
    "//! Generated App API constants, error codes, and `POST /v1/x/databases` wire types.\n"
    "\n"
    "use serde::{Deserialize, Serialize};\n"
    "use serde_json::{Map, Value};\n"
)

ENUM_MAP = {
    ("read", "submit", "write"): ("Role", "Grant role in a shared database."),
    ("read",): ("AnyRole", "Open-link role (`\"read\"`)."),
    ("register", "reuse"): ("DeclareResolution", "Schema declaration outcome."),
    ("confirmed", "refused", "unconfirmed"): (
        "PublishOutcome",
        "Outcome of the latest publish attempt to a shared database.",
    ),
}

NO_EQ_TYPES = {"Value", "Map<String, Value>", "Vec<Map<String, Value>>"}
NO_DEFAULT_ENUMS = {"Role", "AnyRole", "DeclareResolution", "PublishOutcome"}


def snake_case(name: str) -> str:
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()


def pascal_case(name: str) -> str:
    return "".join(part.capitalize() for part in name.split("_"))


def rust_int_literal(value: int) -> str:
    if value >= 10_000:
        return f"{value:_}"
    return str(value)


def unwrap_nullable(schema: dict) -> tuple[dict, bool]:
    branches = schema.get("oneOf")
    if isinstance(branches, list) and len(branches) == 2:
        non_null = [b for b in branches if b.get("type") != "null"]
        if len(non_null) == 1:
            return non_null[0], True
    raw_type = schema.get("type")
    if isinstance(raw_type, list) and "null" in raw_type:
        non_null = [t for t in raw_type if t != "null"]
        if len(non_null) == 1:
            unwrapped = dict(schema)
            unwrapped["type"] = non_null[0]
            return unwrapped, True
    return schema, False


def field_type(schema: dict) -> tuple[str, bool, bool]:
    """Return (rust_type, uses_value, uses_non_default_enum)."""
    inner, nullable = unwrap_nullable(schema)
    if "$ref" in inner:
        target = inner["$ref"].rsplit("/", 1)[-1]
        if target in ("DatabaseSelector", "DatabaseName", "SchemaName"):
            base, has_val, non_def = "String", False, False
        else:
            base, has_val, non_def = target, False, False
    elif "const" in inner:
        val = inner["const"]
        if isinstance(val, bool):
            base, has_val, non_def = "bool", False, False
        else:
            base, has_val, non_def = "String", False, False
    elif "enum" in inner and inner.get("type") == "string":
        key = tuple(inner["enum"])
        if key not in ENUM_MAP:
            raise SystemExit(f"app-client-types: unmapped string enum {key}")
        enum_name = ENUM_MAP[key][0]
        base, has_val, non_def = enum_name, False, enum_name in NO_DEFAULT_ENUMS
    elif inner.get("type") == "string":
        base, has_val, non_def = "String", False, False
    elif inner.get("type") == "boolean":
        base, has_val, non_def = "bool", False, False
    elif inner.get("type") == "integer":
        base, has_val, non_def = "u64", False, False
    elif inner.get("type") == "array":
        item_t, item_val, _ = field_type(inner["items"])
        base, has_val, non_def = f"Vec<{item_t}>", item_val, False
    elif inner.get("type") == "object":
        base, has_val, non_def = "Map<String, Value>", True, False
    else:
        base, has_val, non_def = "Value", True, False
    if nullable:
        return f"Option<{base}>", has_val, False
    return base, has_val, non_def


def collect_db_schemas(schemas: dict) -> tuple[list[str], list[str], list[str]]:
    req_names = [
        m["$ref"].rsplit("/", 1)[-1]
        for m in schemas["DatabasesRequest"]["oneOf"]
    ]
    reply_names = [
        m["$ref"].rsplit("/", 1)[-1]
        for m in schemas["DatabasesReply"]["oneOf"]
    ]
    helpers = sorted(
        k
        for k in schemas
        if k.startswith("Databases")
        and k not in ("DatabasesRequest", "DatabasesReply")
        and k not in req_names
        and k not in reply_names
    )
    return helpers, req_names, reply_names


def emit_constants(spec: dict) -> list[str]:
    lines = [""]
    limits = spec["x-lastdb-limits"]
    for key in sorted(limits):
        val = limits[key]
        rust_ty = "u64" if key == "changes_kept" else "usize"
        lines.append(f"/// `x-lastdb-limits.{key}`.")
        lines.append(f"pub const APP_API_{key.upper()}: {rust_ty} = {rust_int_literal(val)};")
    max_body = spec["x-lastdb-app-socket-max-body-bytes"]
    lines.append("/// `x-lastdb-app-socket-max-body-bytes`.")
    lines.append(f"pub const APP_API_MAX_BODY_BYTES: usize = {rust_int_literal(max_body)};")

    error_props = spec["components"]["schemas"]["Error"]["properties"]
    codes = error_props["code"]["enum"]
    lines.append("")
    lines.append("/// All stable `Error.code` values defined by the App API contract.")
    lines.append(f"pub const APP_API_ERROR_CODES: [&str; {len(codes)}] = [")
    for code in codes:
        lines.append(f'    "{code}",')
    lines.append("];")
    for code in codes:
        lines.append(f'/// App API error code `"{code}"`.')
        lines.append(f'pub const ERR_{code.upper()}: &str = "{code}";')

    reasons = error_props["reason"]["enum"]
    lines.append("")
    lines.append("/// All stable `Error.reason` values defined by the App API contract.")
    joined_reasons = ", ".join(f'"{r}"' for r in reasons)
    lines.append(f"pub const APP_API_ERROR_REASONS: [&str; {len(reasons)}] = [{joined_reasons}];")
    return lines


def emit_enums() -> list[str]:
    lines = []
    for values, (name, doc) in ENUM_MAP.items():
        lines.append("")
        lines.append(f"/// {doc}")
        lines.append("#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]")
        lines.append('#[serde(rename_all = "snake_case")]')
        lines.append(f"pub enum {name} {{")
        for val in values:
            lines.append(f"    {pascal_case(val)},")
        lines.append("}")
    return lines


def emit_struct(
    name: str,
    schema: dict,
    *,
    is_request: bool,
    eq_map: dict[str, bool],
    default_map: dict[str, bool],
) -> list[str]:
    props = schema.get("properties", {})
    required = set(schema.get("required", []))
    addl = schema.get("additionalProperties") is True

    fields = []
    has_eq = not addl
    has_default = True
    for wire_name, prop_schema in props.items():
        if is_request and wire_name == "action":
            continue
        rust_ty, uses_val, non_def = field_type(prop_schema)
        is_req = wire_name in required
        if not is_req and not rust_ty.startswith("Option<"):
            rust_ty = f"Option<{rust_ty}>"
            non_def = False
        if uses_val or rust_ty in NO_EQ_TYPES:
            has_eq = False
        inner_ref = unwrap_nullable(prop_schema)[0].get("$ref", "").rsplit("/", 1)[-1]
        if inner_ref in eq_map and not eq_map[inner_ref]:
            has_eq = False
        if is_req and not rust_ty.startswith("Option<") and inner_ref in default_map and not default_map[inner_ref]:
            has_default = False
        if is_req and non_def:
            has_default = False
        fields.append((wire_name, snake_case(wire_name), rust_ty, is_req))

    eq_map[name] = has_eq
    default_map[name] = has_default

    derives = ["Debug", "Clone"]
    if has_default:
        derives.append("Default")
    derives.append("PartialEq")
    if has_eq:
        derives.append("Eq")
    derives.extend(["Serialize", "Deserialize"])

    lines = ["", f"/// `{name}` from `{SPEC_PATH}`."]
    lines.append(f"#[derive({', '.join(derives)})]")
    if not fields and not addl:
        lines.append(f"pub struct {name} {{}}")
        return lines

    lines.append(f"pub struct {name} {{")
    for wire_name, rust_name, rust_ty, is_req in fields:
        attrs = []
        if wire_name != rust_name:
            attrs.append(f'rename = "{wire_name}"')
        if not is_req:
            attrs.append("default")
            attrs.append('skip_serializing_if = "Option::is_none"')
        if attrs:
            inline = f"    #[serde({', '.join(attrs)})]"
            if len(inline) > 84:
                lines.append("    #[serde(")
                for idx, attr in enumerate(attrs):
                    suffix = "," if idx + 1 < len(attrs) else ""
                    lines.append(f"        {attr}{suffix}")
                lines.append("    )]")
            else:
                lines.append(inline)
        lines.append(f"    pub {rust_name}: {rust_ty},")
    if addl:
        lines.append("    #[serde(default, flatten)]")
        lines.append("    pub extra: Map<String, Value>,")
    lines.append("}")
    return lines


def _collect_refs(node) -> set[str]:
    found: set[str] = set()
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str):
            found.add(ref.rsplit("/", 1)[-1])
        for val in node.values():
            found |= _collect_refs(val)
    elif isinstance(node, list):
        for item in node:
            found |= _collect_refs(item)
    return found


def topological_order(names: list[str], schemas: dict) -> list[str]:
    remaining = set(names)
    deps = {n: (_collect_refs(schemas[n]) & remaining) - {n} for n in names}
    ordered: list[str] = []
    while remaining:
        ready = sorted(n for n in remaining if not (deps[n] & remaining))
        if not ready:
            ordered.extend(sorted(remaining))
            break
        ordered.extend(ready)
        remaining -= set(ready)
    return ordered


def emit_request_enum(schemas: dict, req_names: list[str]) -> list[str]:
    lines = [
        "",
        "/// Tagged `POST /v1/x/databases` request union.",
        "#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]",
        '#[serde(tag = "action")]',
        "pub enum DatabasesRequest {",
    ]
    for name in req_names:
        action = schemas[name]["properties"]["action"]["const"]
        variant = pascal_case(action)
        lines.append(f'    #[serde(rename = "{action}")]')
        lines.append(f"    {variant}({name}),")
    lines.append("}")
    return lines


def render(spec: dict) -> str:
    schemas = spec["components"]["schemas"]
    helpers, req_names, reply_names = collect_db_schemas(schemas)
    ordered_helpers = topological_order(helpers, schemas)
    eq_map: dict[str, bool] = {}
    default_map: dict[str, bool] = {}

    lines = [HEADER.rstrip("\n")]
    lines.extend(emit_constants(spec))
    lines.extend(emit_enums())
    for name in ordered_helpers:
        lines.extend(
            emit_struct(name, schemas[name], is_request=False, eq_map=eq_map, default_map=default_map)
        )
    for name in req_names:
        lines.extend(
            emit_struct(name, schemas[name], is_request=True, eq_map=eq_map, default_map=default_map)
        )
    lines.extend(emit_request_enum(schemas, req_names))
    for name in reply_names:
        lines.extend(
            emit_struct(name, schemas[name], is_request=False, eq_map=eq_map, default_map=default_map)
        )
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help=f"regenerate {OUT_PATH}")
    mode.add_argument("--check", action="store_true", help=f"verify {OUT_PATH} is up to date")
    args = parser.parse_args()

    spec = json.loads((ROOT / SPEC_PATH).read_text(encoding="utf-8"))
    generated = render(spec)
    out = ROOT / OUT_PATH
    if args.write:
        out.write_text(generated, encoding="utf-8")
        print(f"app-client-types: wrote {OUT_PATH} ({len(generated.splitlines())} lines)")
        return 0
    if not out.is_file() or out.read_text(encoding="utf-8") != generated:
        print(
            f"app-client-types: FAIL {OUT_PATH} is out of date; "
            "run: python3 scripts/lints/app_client_types.py --write",
            file=sys.stderr,
        )
        return 1
    print(f"app-client-types: OK lines={len(generated.splitlines())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
