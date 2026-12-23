#!/usr/bin/env python3
"""Generate a standalone synchronous Python app client from the app OpenAPI snapshot.

Consumers run this script from a pinned LastDB checkout with `--output` set to a source file
inside their app. The generated file is self-contained and has no runtime build dependency.
"""

import argparse
import ast
from graphlib import TopologicalSorter
import json
import pprint
import sys
from pathlib import Path

if __package__:
    from .sdk_replies import tagged_payloads
else:
    from sdk_replies import tagged_payloads

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "contracts/snapshots/lastdb-app-api.openapi.json"
RUNTIME = Path(__file__).with_name("python_sdk_runtime.py")
SUPPORTED = {
    "$ref", "type", "enum", "const", "nullable", "minimum", "maximum", "minLength",
    "maxLength", "pattern", "minItems", "maxItems", "uniqueItems", "items", "required",
    "properties", "additionalProperties", "minProperties", "maxProperties", "oneOf", "anyOf", "allOf", "not",
}
PROSE = {"description", "title", "default", "examples", "deprecated", "format"}
METHODS = ("get", "post", "put", "patch", "delete")


def fail(where, message):
    raise SystemExit(f"python-sdk-gen: {where}: {message}")


def validate_schema(schema, where):
    if isinstance(schema, bool):
        return
    if not isinstance(schema, dict):
        fail(where, "schema is not an object")
    for key, value in schema.items():
        if key.startswith("x-") or key in PROSE:
            continue
        if key not in SUPPORTED:
            fail(where, f"unsupported schema keyword {key}")
        if key == "$ref" and (not isinstance(value, str) or not value.startswith("#/components/schemas/")):
            fail(where, f"unsupported reference {value!r}")
        elif key == "properties":
            for name, child in value.items():
                validate_schema(child, f"{where}.{name}")
        elif key in ("items", "additionalProperties", "not"):
            validate_schema(value, f"{where}/{key}")
        elif key in ("oneOf", "anyOf", "allOf"):
            for index, child in enumerate(value):
                validate_schema(child, f"{where}/{key}/{index}")


def stripped(schema):
    if isinstance(schema, bool):
        return schema
    return {
        key: stripped(value) if key in ("items", "additionalProperties", "not") else
        {name: stripped(child) for name, child in value.items()} if key == "properties" else
        [stripped(child) for child in value] if key in ("oneOf", "anyOf", "allOf") else value
        for key, value in schema.items()
        if key not in PROSE and (not key.startswith("x-") or key == "x-lastdb-open")
    }


def schema_name(schema, where):
    if not isinstance(schema, dict) or not isinstance(schema.get("$ref"), str):
        fail(where, "request and reply bodies must name a component schema")
    prefix = "#/components/schemas/"
    ref = schema["$ref"]
    if not ref.startswith(prefix) or "/" in ref[len(prefix):]:
        fail(where, f"unsupported schema reference {ref!r}")
    return ref[len(prefix):]


def body_schema(document, node, where):
    ref = node.get("$ref", "") if isinstance(node, dict) else ""
    if ref.startswith("#/components/requestBodies/") or ref.startswith("#/components/responses/"):
        target = document
        for part in ref.lstrip("#/").split("/"):
            target = target[part]
        node = target
    schema = (((node.get("content") or {}).get("application/json") or {}).get("schema"))
    return schema_name(schema, where) if schema is not None else None


def resolved_parameter(document, parameter):
    ref = parameter.get("$ref") if isinstance(parameter, dict) else None
    if not ref:
        return parameter
    target = document
    for part in ref.lstrip("#/").split("/"):
        target = target[part]
    return target


def operation_routes(document):
    routes = {}
    security_schemes = document.get("components", {}).get("securitySchemes", {})
    for path, path_item in document.get("paths", {}).items():
        for method in METHODS:
            operation = path_item.get(method)
            if not operation:
                continue
            operation_id = operation.get("operationId")
            if not operation_id or operation_id in routes:
                fail(path, f"missing or duplicate operationId {operation_id!r}")
            path_params, query_params, header_params = {}, {}, {}
            headers = []
            for parameter_ref in path_item.get("parameters", []) + operation.get("parameters", []):
                parameter = resolved_parameter(document, parameter_ref)
                place, name = parameter.get("in"), parameter.get("name")
                shape = stripped(parameter.get("schema", {}))
                if place == "path":
                    path_params[name] = {"required": bool(parameter.get("required")), "schema": shape}
                elif place == "query":
                    query_params[name] = {"required": bool(parameter.get("required")), "schema": shape}
                elif place == "header":
                    headers.append(name)
                    header_params[name.lower()] = {"name": name, "required": bool(parameter.get("required")), "schema": shape}
            for requirement in operation.get("security", document.get("security", [])):
                for scheme_name in requirement:
                    scheme = security_schemes.get(scheme_name, {})
                    if scheme.get("in") == "header":
                        headers.append(scheme.get("name"))
            request = None
            required = False
            if "requestBody" in operation:
                request_node = operation["requestBody"]
                request = body_schema(document, request_node, f"{method.upper()} {path} request")
                request_required = request_node
                ref = request_node.get("$ref") if isinstance(request_node, dict) else None
                if ref:
                    request_required = document
                    for part in ref.lstrip("#/").split("/"):
                        request_required = request_required[part]
                required = bool(request_required.get("required"))
            replies, action_replies = {}, {}
            for status, response in operation.get("responses", {}).items():
                name = body_schema(document, response, f"{method.upper()} {path} {status}")
                if name:
                    replies[str(status)] = name
            for action, value in operation.get("x-lastdb-action-replies", {}).items():
                action_replies[action] = schema_name(value, f"{operation_id} action {action}")
            routes[operation_id] = {
                "method": method.upper(), "path": path, "request": request,
                "request_required": required, "path_params": path_params,
                "query_params": query_params, "headers": sorted(set(headers)),
                "header_params": header_params,
                "replies": replies, "action_replies": action_replies,
                "batch_limit": operation.get("x-lastdb-batch-limit"),
            }
    return routes


def py_type(schema):
    if "$ref" in schema:
        return schema["$ref"].rsplit("/", 1)[1]
    if "enum" in schema:
        return "Literal[" + ", ".join(repr(item) for item in schema["enum"]) + "]"
    if "const" in schema:
        return f"Literal[{schema['const']!r}]"
    if "oneOf" in schema or "anyOf" in schema:
        return "Union[" + ", ".join(py_type(item) for item in schema.get("oneOf", schema.get("anyOf", []))) + "]"
    kind = schema.get("type")
    if isinstance(kind, list):
        return "Union[" + ", ".join(py_type({"type": item}) for item in kind) + "]"
    if kind == "array":
        return f"list[{py_type(schema.get('items', {}))}]"
    if kind == "object":
        return "dict[str, Any]"
    return {"string": "str", "integer": "int", "number": "float", "boolean": "bool", "null": "None"}.get(kind, "Any")


def render_types(schemas):
    lines = []
    aliases = {}
    tagged = {}
    for name, schema in sorted(schemas.items()):
        if isinstance(schema, dict) and (payloads := tagged_payloads(name, schema, fail)):
            tagged[name] = payloads
            continue
        if not isinstance(schema, dict) or schema.get("type") != "object" or not isinstance(schema.get("properties"), dict):
            aliases[name] = py_type(schema)
            continue
        required = set(schema.get("required", []))
        optional = set(schema["properties"]) - required
        if required and optional:
            lines.append(f"class _{name}Required(TypedDict):")
            for field in schema["properties"]:
                if field in required:
                    lines.append(f"    {field}: {py_type(schema['properties'][field])}")
            lines.extend(("", f"class {name}(_{name}Required, total=False):"))
            for field in schema["properties"]:
                if field in optional:
                    lines.append(f"    {field}: {py_type(schema['properties'][field])}")
        else:
            lines.append(f"class {name}(TypedDict{', total=False' if optional else ''}):")
            for field, value in schema["properties"].items():
                lines.append(f"    {field}: {py_type(value)}")
        if not schema["properties"]:
            lines.append("    pass")
        lines.append("")
    # A tagged variant inherits the fields of its payload and adds the tag.
    for name, payloads in tagged.items():
        variants = []
        for tag, payload in payloads.items():
            variant = f"_{name}_{payload}"
            lines.extend((f"class {variant}({payload}):", f"    kind: Literal[{tag!r}]", ""))
            variants.append(variant)
        variants.append(f"_Unknown{name}")
        lines.extend((f"class _Unknown{name}(TypedDict):", "    kind: str", ""))
        aliases[name] = "Union[" + ", ".join(variants) + "]"
    # Object annotations are postponed. Alias expressions are evaluated on import.
    dependencies = {
        name: sorted({node.id for node in ast.walk(ast.parse(value, mode="eval"))
                      if isinstance(node, ast.Name) and node.id in aliases})
        for name, value in aliases.items()
    }
    for name in TopologicalSorter(dependencies).static_order():
        lines.append(f"{name} = {aliases[name]}")
    lines.append("")
    return "\n".join(lines)


def render():
    try:
        document = json.loads(SOURCE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        fail(str(SOURCE), f"cannot read OpenAPI snapshot: {error}")
    version = document.get("x-lastdb-app-api-version")
    if type(version) is not int or str(document.get("info", {}).get("version")) != str(version):
        fail("app API version", f"expected matching snapshot versions, got {version!r}")
    schemas = document.get("components", {}).get("schemas", {})
    for name, schema in schemas.items():
        validate_schema(schema, name)
    statuses = document["x-lastdb-error-http-status"]
    if set(statuses) != set(schemas["ErrorCode"]["enum"]):
        fail("error status", "expected a status for every declared error code")
    data = {
        "ERROR_HTTP_STATUS": statuses,
        "APP_API_VERSION": version,
        "SOCKET_RULE": document.get("x-lastdb-socket") or {},
        "ROUTES": operation_routes(document),
        "SCHEMAS": {name: stripped(schema) for name, schema in schemas.items()},
    }
    runtime = RUNTIME.read_text(encoding="utf-8")
    records = RUNTIME.with_name("python_sdk_records.py.in").read_text(encoding="utf-8")
    marker = "# --- generated contract data ---\n"
    types_marker = "# --- generated type declarations ---\n"
    if runtime.count(marker) != 1 or runtime.count(types_marker) != 1:
        fail(RUNTIME.name, "runtime template markers must each appear once")
    first, tail = runtime.split(marker)
    marker_tail, rest = tail.split(types_marker)
    generated = [
        "# GENERATED by scripts/ci/python_sdk_gen.py from the App API OpenAPI snapshot.\n",
        "# Source: contracts/snapshots/lastdb-app-api.openapi.json. Do not edit.\n",
        "# Generate from a pinned LastDB checkout with: python3 scripts/ci/python_sdk_gen.py --write --output PATH\n",
        "# lint:file-size-ok generated operation, schema, and TypedDict data from the app contract\n",
        first,
    ]
    for name, value in data.items():
        generated.append(f"{name} = {pprint.pformat(value, width=100, sort_dicts=True)}\n")
    generated.extend((marker_tail, render_types(schemas), "\n", records, rest))
    return "".join(generated)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, help="generated Python source path")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="write the generated source (default)")
    mode.add_argument("--check", action="store_true", help="fail if output differs")
    args = parser.parse_args()
    output = Path(args.output).expanduser()
    expected = render()
    if args.check:
        try:
            actual = output.read_text(encoding="utf-8")
        except OSError as error:
            fail(str(output), f"cannot read generated source: {error}")
        if actual != expected:
            fail(str(output), "is stale; regenerate it from the pinned LastDB checkout")
        return
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(expected, encoding="utf-8")


if __name__ == "__main__":
    main()
