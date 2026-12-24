#!/usr/bin/env python3
"""Generate the Python script contract module from the OpenAPI snapshots (--write).

The module is scripts/lib/lastdb_contract_generated.py. It is not committed: scripts import
`lastdb_contract` (scripts/lib/lastdb_contract.py), which calls `write()` here when the module
is missing or older than the snapshots or this generator. The generated module holds the
versions, the app/owner route table, the action reply maps, every app/owner component schema,
the LastDB Cloud component schemas, and the node-release key sets derived from
`lastdb-cloud.openapi.json`, plus one strict validator, request builders and a Unix-socket
call helper that checks the request before it is sent and the reply after it arrives.
Scripts use it instead of building API bodies or key sets by hand.
"""

import argparse
import json
import os
import pprint
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCES = (
    ("app", "contracts/snapshots/lastdb-app-api.openapi.json"),
    ("owner", "contracts/snapshots/lastdb-owner-api.openapi.json"),
)
CLOUD_SOURCE = "contracts/snapshots/lastdb-cloud.openapi.json"
OUT = "scripts/lib/lastdb_contract_generated.py"
METHODS = ("get", "post", "put", "patch", "delete")
# Keywords the validator implements. Any other keyword fails generation, so a
# constraint in the contract is never silently ignored.
ALLOWED = {
    "$ref", "type", "enum", "const", "nullable", "minimum", "maximum", "minLength",
    "maxLength", "pattern", "minItems", "maxItems", "uniqueItems", "items", "required",
    "properties", "additionalProperties", "minProperties", "maxProperties", "oneOf", "anyOf", "allOf", "not",
}
PROSE = {"description", "title", "default", "examples", "format"}
SCHEMA_PREFIX = "#/components/schemas/"
TARGET = Path(__file__).with_name("python_contract_target.py")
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
        elif key in ("items", "additionalProperties", "not"):
            out[key] = strip(value, f"{where}/{key}")
        elif key in ("oneOf", "anyOf", "allOf"):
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


def store_schema(schemas, name, schema, where):
    """Shared definitions must agree as JSON, including boolean constants."""
    previous = schemas.setdefault(name, schema)
    if previous is not schema and json.dumps(previous, sort_keys=True) != json.dumps(schema, sort_keys=True):
        fail(where, f"component {name} differs between the app and owner documents")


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
    store_schema(schemas, name, stripped, where)
    return name


def operation_entry(document, surface, method, path, operation, security_headers, schemas):
    where = f"{method.upper()} {path}"
    entry = {
        "surface": surface, "method": method.upper(), "path": path,
        "request": None, "request_required": False,
        "path_params": {}, "query": {}, "headers": {h.lower(): {"type": "string"} for h in security_headers},
        "required_query": [], "required_headers": [],
        "replies": {}, "action_replies": {}, "batch_limit": operation.get("x-lastdb-batch-limit"),
    }
    for param in operation.get("parameters") or []:
        param = resolve(document, param, where)
        place, name = param.get("in"), param.get("name")
        field = {"path": "path_params", "query": "query", "header": "headers"}.get(place)
        if field is None:
            fail(where, f"unsupported parameter location {place!r}")
        key = name.lower() if place == "header" else name
        schema = strip(param.get("schema", {}), f"{where} {place} {name}")
        if place == "query" and schema.get("type") not in ("string", "boolean", "integer"):
            fail(where, f"unsupported query type for {name}")
        entry[field][key] = schema
        if place != "path" and param.get("required"):
            entry["required_" + field].append(key)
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
        store_schema(schemas, name, stripped, label)


def load():
    documents = {}
    for surface, rel in SOURCES:
        try:
            documents[surface] = json.loads((ROOT / rel).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            fail(rel, f"cannot be read: {error}")
    return documents


def object_key_sets(schemas, name):
    """Required and optional property names of a closed object schema."""
    schema = schemas.get(name)
    if not isinstance(schema, dict) or schema.get("type") != "object":
        fail(name, "cloud schema is not a closed object")
    props = schema.get("properties") or {}
    if not isinstance(props, dict) or not props:
        fail(name, "cloud schema has no properties")
    required = frozenset(schema.get("required") or [])
    names = frozenset(props)
    if not required.issubset(names):
        fail(name, f"required names missing from properties: {sorted(required - names)}")
    return required, names - required


def load_cloud_contract():
    rel = CLOUD_SOURCE
    try:
        document = json.loads((ROOT / rel).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        fail(rel, f"cannot be read: {error}")
    schemas = {}
    merge_schemas(schemas, document, "cloud")
    objects = {}
    paths = {}
    signed = {"nodeList", "nodeListSig", "registrySignedReleaseList", "registrySignedRank",
              "registrySignedRecommend", "registrySignedStore", "registrySignedHealth"}
    for path, methods in document["paths"].items():
        for method, operation in methods.items():
            name = operation.get("operationId")
            if not name or name in paths:
                fail(f"{method} {path}", f"missing or duplicate Cloud operationId {name!r}")
            paths[name] = path
        operation = methods.get("get", {})
        name = operation.get("operationId")
        if name not in signed:
            continue
        base, marker, rest = path.partition("/{channel}")
        success = [int(code) for code in operation["responses"] if code.startswith("2")]
        if not marker or len(success) != 1 or name in objects:
            fail(path, "expected one channel-relative object and one success status")
        objects[name] = (base, marker[1:] + rest, success[0])
    if set(objects) != signed:
        fail("cloud", "missing signed object route")
    # The `kind` of each signed document and statement is also the label its signature
    # covers (`label ‖ 0x00 ‖ SHA-256(bytes)`). Scripts take it from here, never write it.
    kinds = {}
    for name in ("VersionedInterfaceListDoc", "RankDocumentDto", "RecommendDocumentDto",
                 "StoreDocumentDto", "HealthDocumentDto", "NodeList", "AppReleaseStatement",
                 "AppProfileStatement", "AppKeyRotationStatement"):
        kind = ((document["components"]["schemas"].get(name) or {}).get("properties") or {}).get("kind") or {}
        if not isinstance(kind.get("const"), str):
            fail(name, "a signed document must state its kind as a const")
        kinds[name] = kind["const"]
    return schemas, objects, kinds, paths


def contract(documents):
    versions = {surface: str(doc.get("info", {}).get("version")) for surface, doc in documents.items()}
    if not all(version.isdigit() for version in versions.values()):
        fail("info.version", f"the app and owner documents must each carry a decimal version: {versions}")
    if int(versions["app"]) != documents["app"].get("x-lastdb-app-api-version"):
        fail("info.version", f"the app document's version is not x-lastdb-app-api-version: {versions}")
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
    cloud_schemas, objects, kinds, cloud_paths = load_cloud_contract()
    list_required, list_optional = object_key_sets(cloud_schemas, "NodeList")
    entry_required, entry_optional = object_key_sets(cloud_schemas, "Release")
    envelope_required, envelope_optional = object_key_sets(cloud_schemas, "IndexSignatureEnvelope")
    binary_required, binary_optional = object_key_sets(cloud_schemas, "Binary")
    rollout_required, rollout_optional = object_key_sets(cloud_schemas, "Rollout")
    if envelope_optional or binary_optional or rollout_optional:
        fail("cloud", "IndexSignatureEnvelope, Binary, and Rollout must have no optional fields")
    return {
        "CLOUD_PATHS": cloud_paths,
        "SIGNED_OBJECTS": objects,
        "SIGNED_KINDS": kinds,
        "ERROR_HTTP_STATUS": documents["app"]["x-lastdb-error-http-status"],
        "API_VERSION": int(versions["owner"]),
        "APP_API_VERSION": documents["app"].get("x-lastdb-app-api-version"),
        "OWNER_SOCKET_FILE": (documents["owner"].get("x-lastdb-socket") or {}).get("owner_socket"),
        "APP_SOCKET_FILE": (documents["owner"].get("x-lastdb-socket") or {}).get("app_socket"),
        "ROUTES": routes,
        "SCHEMAS": schemas,
        "CLOUD_SCHEMAS": cloud_schemas,
        "NODE_LIST_KEYS": list_required,
        "OPTIONAL_LIST_KEYS": list_optional,
        "ENTRY_KEYS": entry_required,
        "WITHDRAWN_KEYS": entry_optional,
        "ENVELOPE_KEYS": envelope_required,
        "BINARY_KEYS": binary_required,
        "ROLLOUT_KEYS": rollout_required,
    }


def render(data):
    runtime = RUNTIME.read_text(encoding="utf-8")
    marker = "# --- generated data ---\n"
    if runtime.count(marker) != 1:
        fail(RUNTIME.name, "the runtime template must hold one generated data marker")
    head, tail = runtime.split(marker)
    lines = [
        "# GENERATED by scripts/ci/python_contract.py from the OpenAPI snapshots. Not committed; do not edit.\n",
        "# Source: contracts/snapshots/lastdb-app-api.openapi.json, lastdb-owner-api.openapi.json,\n",
        "# and lastdb-cloud.openapi.json (CLOUD_SCHEMAS and node-list key sets).\n",
        "# Runtime: scripts/ci/python_contract_runtime.py.\n",
        "# lint:file-size-ok generated from the OpenAPI snapshots; one entry per route and schema\n",
        head,
    ]
    for name, value in data.items():
        lines.append(f"{name} = {pprint.pformat(value, width=110, sort_dicts=True)}\n")
    lines.append(tail)
    lines.append("\n" + TARGET.read_text(encoding="utf-8"))
    return "".join(lines)


def inputs():
    """The files the generated module is made from; it is stale when one is newer."""
    return (
        [ROOT / rel for _surface, rel in SOURCES]
        + [ROOT / CLOUD_SOURCE, Path(__file__).resolve(), RUNTIME, TARGET]
    )


def write():
    """Write the module. A temporary file and a rename keep concurrent writers and readers
    from seeing a partial module."""
    out = ROOT / OUT
    out.parent.mkdir(parents=True, exist_ok=True)
    text = render(contract(load()))
    handle, temporary = tempfile.mkstemp(prefix=".lastdb_contract.", suffix=".tmp", dir=out.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(text)
        os.chmod(temporary, 0o644)
        os.replace(temporary, out)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", required=True, help="write the module")
    parser.parse_args()
    write()
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
