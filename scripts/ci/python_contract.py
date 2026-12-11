#!/usr/bin/env python3
"""Generate scripts/lib/lastdb_contract.py from the app and owner OpenAPI snapshots (--write / --check).

The generated module holds the versions, the route table, the action reply maps and
every component schema as Python data, plus one strict validator, request builders
and a Unix-socket call helper that checks the request before it is sent and the
reply after it arrives. Scripts use it instead of building API bodies by hand.
"""

import argparse
import json
import pprint
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCES = (
    ("app", "contracts/snapshots/lastdb-app-api.openapi.json"),
    ("owner", "contracts/snapshots/lastdb-owner-api.openapi.json"),
)
OUT = "scripts/lib/lastdb_contract.py"
METHODS = ("get", "post", "put", "patch", "delete")
# Keywords the validator implements. Any other keyword fails generation, so a
# constraint in the contract is never silently ignored.
ALLOWED = {
    "$ref", "type", "enum", "const", "nullable", "minimum", "maximum", "minLength",
    "maxLength", "pattern", "minItems", "maxItems", "uniqueItems", "items", "required",
    "properties", "additionalProperties", "minProperties", "maxProperties", "oneOf", "anyOf",
}
PROSE = {"description", "title", "default", "examples"}
SCHEMA_PREFIX = "#/components/schemas/"
RUNTIME = Path(__file__).with_name("python_contract_runtime.py")


def fail(where, message):
    raise SystemExit(f"python-contract: {where}: {message}")


def strip(schema, where):
    """Keep only validation keywords. Prose and vendor keys are dropped."""
    if isinstance(schema, bool):
        return schema
    if not isinstance(schema, dict):
        fail(where, "schema is not an object")
    out = {}
    for key, value in schema.items():
        if key in PROSE or key.startswith("x-"):
            continue
        if key not in ALLOWED:
            fail(where, f"unsupported keyword {key}")
        if key == "$ref":
            ref_name(value, where)
            out[key] = value
        elif key == "properties":
            out[key] = {name: strip(sub, f"{where}.{name}") for name, sub in value.items()}
        elif key in ("items", "additionalProperties"):
            out[key] = strip(value, f"{where}/{key}")
        elif key in ("oneOf", "anyOf"):
            out[key] = [strip(sub, f"{where}/{key}/{i}") for i, sub in enumerate(value)]
        else:
            out[key] = value
    return out


def ref_name(ref, where):
    if not isinstance(ref, str) or not ref.startswith(SCHEMA_PREFIX) or "/" in ref[len(SCHEMA_PREFIX):]:
        fail(where, f"$ref is not a component schema: {ref!r}")
    return ref[len(SCHEMA_PREFIX):]


def resolve(document, node, where):
    """Follow one local `$ref` to a non-schema component (a response)."""
    ref = node.get("$ref") if isinstance(node, dict) else None
    if ref is None:
        return node
    target = document
    for part in ref.lstrip("#/").split("/"):
        if not isinstance(target, dict) or part not in target:
            fail(where, f"ref does not resolve: {ref}")
        target = target[part]
    return target


def body_schema(document, node, where, schemas):
    """The component name of a JSON body, or None when the body is not JSON.

    An inline schema is allowed only in a shared response component; it is kept
    under that response's name.
    """
    shared = node.get("$ref", "") if isinstance(node, dict) else ""
    node = resolve(document, node, where)
    schema = ((node.get("content") or {}).get("application/json") or {}).get("schema")
    if schema is None:
        return None
    if not set(schema) - {"$ref", "description"}:
        return ref_name(schema["$ref"], where)
    if not shared.startswith("#/components/responses/"):
        fail(where, "an inline body schema must sit in a response component")
    name = "response:" + shared.rsplit("/", 1)[1]
    stripped = strip(schema, where)
    if schemas.setdefault(name, stripped) != stripped:
        fail(where, f"response {name} differs between the app and owner documents")
    return name


def operation_entry(document, surface, method, path, operation, security_headers, schemas):
    where = f"{method.upper()} {path}"
    entry = {
        "surface": surface, "method": method.upper(), "path": path,
        "request": None, "request_required": False,
        "path_params": [], "query": {}, "headers": sorted(security_headers),
        "replies": {}, "action_replies": {},
    }
    for param in operation.get("parameters") or []:
        param = resolve(document, param, where)
        place, name = param.get("in"), param.get("name")
        if place == "path":
            entry["path_params"].append(name)
        elif place == "query":
            entry["query"][name] = strip(param.get("schema") or {}, f"{where} query {name}")
        elif place == "header":
            entry["headers"] = sorted(set(entry["headers"]) | {name})
        else:
            fail(where, f"unsupported parameter location {place!r}")
    if "requestBody" in operation:
        request = operation["requestBody"]
        entry["request"] = body_schema(document, request, where + " request", schemas)
        entry["request_required"] = bool(resolve(document, request, where).get("required"))
    for status, response in (operation.get("responses") or {}).items():
        entry["replies"][str(status)] = body_schema(document, response, f"{where} {status}", schemas)
    for action, schema in (operation.get("x-lastdb-action-replies") or {}).items():
        entry["action_replies"][action] = ref_name(schema.get("$ref"), f"{where} action {action}")
    return entry


def merge_schemas(schemas, document, label):
    for name, schema in ((document.get("components") or {}).get("schemas") or {}).items():
        stripped = strip(schema, f"{label} {name}")
        if name in schemas and schemas[name] != stripped:
            fail(label, f"component {name} differs between the app and owner documents")
        schemas[name] = stripped


def load():
    documents = {}
    for surface, rel in SOURCES:
        try:
            documents[surface] = json.loads((ROOT / rel).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            fail(rel, f"cannot be read: {error}")
    return documents


def contract(documents):
    versions = {surface: str(doc.get("info", {}).get("version")) for surface, doc in documents.items()}
    if len(set(versions.values())) != 1 or not versions["app"].isdigit():
        fail("info.version", f"the app and owner documents disagree or are not numeric: {versions}")
    schemas, routes = {}, {}
    for surface, document in documents.items():
        merge_schemas(schemas, document, surface)
        security = {
            scheme["name"]
            for scheme in ((document.get("components") or {}).get("securitySchemes") or {}).values()
            if scheme.get("in") == "header"
        }
        for path, item in (document.get("paths") or {}).items():
            for method in METHODS:
                if method not in item:
                    continue
                operation = item[method]
                operation_id = operation.get("operationId")
                if not operation_id or operation_id in routes:
                    fail(f"{method} {path}", f"missing or duplicate operationId {operation_id!r}")
                routes[operation_id] = operation_entry(
                    document, surface, method, path, operation, security, schemas)
    for operation_id, route in routes.items():
        names = [route["request"], *route["replies"].values(), *route["action_replies"].values()]
        for name in names:
            if name is not None and name not in schemas:
                fail(operation_id, f"names unknown component {name}")
    return {
        "API_VERSION": int(versions["app"]),
        "APP_API_VERSION": documents["app"].get("x-lastdb-app-api-version"),
        "OWNER_SOCKET_FILE": (documents["owner"].get("x-lastdb-socket") or {}).get("owner_socket"),
        "APP_SOCKET_FILE": (documents["owner"].get("x-lastdb-socket") or {}).get("app_socket"),
        "ROUTES": routes,
        "SCHEMAS": schemas,
    }


def render(data):
    runtime = RUNTIME.read_text(encoding="utf-8")
    marker = "# --- generated data ---\n"
    if runtime.count(marker) != 1:
        fail(RUNTIME.name, "the runtime template must hold one generated data marker")
    head, tail = runtime.split(marker)
    lines = [
        "# GENERATED by scripts/ci/python_contract.py --write. Do not edit.\n",
        "# Source: contracts/snapshots/lastdb-app-api.openapi.json and lastdb-owner-api.openapi.json.\n",
        "# Runtime: scripts/ci/python_contract_runtime.py.\n",
        "# lint:file-size-ok generated from the OpenAPI snapshots; one entry per route and schema\n",
        head,
    ]
    for name, value in data.items():
        lines.append(f"{name} = {pprint.pformat(value, width=110, sort_dicts=True)}\n")
    lines.append(tail)
    return "".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="regenerate the Python contract module")
    mode.add_argument("--check", action="store_true", help="fail when the module differs from the snapshots")
    args = parser.parse_args()
    text = render(contract(load()))
    out = ROOT / OUT
    if args.write:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
        print(f"wrote {OUT}")
        return 0
    current = out.read_text(encoding="utf-8") if out.is_file() else ""
    if current != text:
        print(f"::error::{OUT} is stale. Run: python3 scripts/ci/python_contract.py --write")
        return 1
    print(f"{OUT} matches the snapshots")
    return 0


if __name__ == "__main__":
    sys.exit(main())
