"""The SDK model of the two OpenAPI snapshots: one list of calls.

`scripts/ci/ts_sdk_gen.py` builds the TypeScript client from this model. The Rust client is
generated at build time by `lastdb_app_client/build.rs`, whose model (`lastdb_app_client/build/`)
is the Rust port of this file: both derive every method name from the same operationIds with
the same word split, so `scripts/lints/sdk_interface.py` checks both method sets here. Every
fact comes from the snapshots, which `contracts/lastdb_api` generates:

  operations     `paths`: method, path, operationId, request and reply schema
                 (`x-lastdb-request`, `x-lastdb-reply`), success statuses, path and query
                 parameters, request headers with `required` and `x-lastdb-header-source`,
                 the list limit (`x-lastdb-batch-limit`), whether a failed item of that list
                 is sent again on its own (`x-lastdb-item-retry`) and the actions of an action
                 route (`x-lastdb-action-requests`, `x-lastdb-action-replies`)
  errors         `ErrorCode`: the codes, `x-lastdb-retryable` and `x-lastdb-retry`
  socket         `x-lastdb-socket`: the socket and app id rule
  constants      `info.version`, `x-lastdb-app-api-version`, `x-lastdb-limits`

Method names: an operation is its operationId (TypeScript) or its snake_case form (Rust). An
action of an action route is `<operationId><Action>Action` (`databasesCreateAction`,
`databases_create_action`): the suffix keeps an action apart from an owner route of the same
words (`databasesCreate` is `POST /api/databases`).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sdk_replies  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
APP_API = "contracts/snapshots/lastdb-app-api.openapi.json"
OWNER_API = "contracts/snapshots/lastdb-owner-api.openapi.json"
REF_PREFIX = "#/components/schemas/"
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
HEADER_SOURCES = ("client_name", "app_id", "process_id", "caller")
SOCKET_KEYS = ("path_env", "home_env", "default_home", "owner_socket", "app_socket", "app_env")
RETRY_KEYS = ("attempts", "first_delay_ms", "max_wait_secs", "timeout_ms")
METHODS = ("get", "post")


class ModelError(SystemExit):
    pass


def fail(where, message):
    raise ModelError(f"sdk-model: {where}: {message}")


def ref_name(ref, where):
    if not (isinstance(ref, str) and ref.startswith(REF_PREFIX)):
        fail(where, f"not a component $ref: {ref!r}")
    name = ref[len(REF_PREFIX):]
    if not IDENT.match(name):
        fail(where, f"schema name {name!r} is not an identifier")
    return name


def words(text):
    """Split camelCase, PascalCase, snake_case and kebab-case into lowercase words."""
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", text)
    spaced = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1 \2", spaced)
    return [w.lower() for w in re.split(r"[\s_\-]+", spaced) if w]


def camel(text):
    parts = words(text)
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def pascal(text):
    return "".join(p.capitalize() for p in words(text))


def snake(text):
    return "_".join(words(text))


def header_option(name):
    """The option name of a caller header: `Idempotency-Key` -> idempotency key."""
    prefix = "x-lastdb-"
    parts = words(name[len(prefix):] if name.lower().startswith(prefix) else name)
    if not parts:
        fail(name, "header has no option name")
    return parts


def load(snapshots=None):
    base = Path(snapshots) if snapshots else ROOT / "contracts" / "snapshots"
    docs = {}
    for label, rel in (("app", APP_API), ("owner", OWNER_API)):
        path = base / Path(rel).name
        try:
            docs[label] = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            fail(path, str(error))
    return docs["app"], docs["owner"]


def check_object_fields(schema, where):
    """Every record must say how to handle unknown fields, including inline variants."""
    if not isinstance(schema, dict):
        return
    if "properties" in schema and "additionalProperties" not in schema:
        fail(where, "declare additionalProperties explicitly so SDK validators agree on unknown fields")
    for name, field in schema.get("properties", {}).items():
        check_object_fields(field, f"{where}.{name}")
    for key in ("items", "additionalProperties"):
        check_object_fields(schema.get(key), f"{where}.{key}")
    for key in ("oneOf", "anyOf", "allOf", "prefixItems"):
        for i, variant in enumerate(schema.get(key, [])):
            check_object_fields(variant, f"{where}.{key}[{i}]")


def merged_schemas(app, owner):
    merged = {}
    for doc, label in ((app, APP_API), (owner, OWNER_API)):
        schemas = (doc.get("components") or {}).get("schemas")
        if not isinstance(schemas, dict) or not schemas:
            fail(label, "components.schemas missing")
        for name, schema in schemas.items():
            if name in merged and merged[name] != schema:
                fail(name, "the app and owner documents define this schema differently")
            check_object_fields(schema, name)
            merged[name] = schema
    return merged


def socket_rule(app, owner):
    rules = [doc.get("x-lastdb-socket") for doc in (app, owner)]
    for rule in rules:
        if not isinstance(rule, dict) or any(not isinstance(rule.get(k), str) or not rule.get(k) for k in SOCKET_KEYS):
            fail("x-lastdb-socket", f"needs the string fields {', '.join(SOCKET_KEYS)}")
    if rules[0] != rules[1]:
        fail("x-lastdb-socket", "the app and owner documents differ")
    return {key: rules[0][key] for key in SOCKET_KEYS}


def error_model(schemas):
    code = schemas.get("ErrorCode")
    if not isinstance(code, dict) or not isinstance(code.get("enum"), list):
        fail("ErrorCode", "missing string enum")
    codes = code["enum"]
    retryable = code.get("x-lastdb-retryable")
    if not isinstance(retryable, list) or any(c not in codes for c in retryable):
        fail("ErrorCode", "x-lastdb-retryable must list codes of the enum")
    retry = code.get("x-lastdb-retry")
    if not isinstance(retry, dict) or any(not isinstance(retry.get(k), int) for k in RETRY_KEYS):
        fail("ErrorCode", f"x-lastdb-retry needs integers {', '.join(RETRY_KEYS)}")
    return {
        "codes": list(codes),
        "retryable": list(retryable),
        "retry": {key: retry[key] for key in RETRY_KEYS},
    }


def success_responses(op, where):
    out = {}
    for status, response in (op.get("responses") or {}).items():
        if not (isinstance(status, str) and status.startswith("2")):
            continue
        try:
            schema = response["content"]["application/json"]["schema"]
        except (KeyError, TypeError):
            fail(where, f"response {status} has no JSON schema")
        out[status] = ref_name(schema.get("$ref"), f"{where} {status}")
    if not out:
        fail(where, "no success response")
    return out


def operation(doc, surface, method, path, op, schemas):
    where = f"{method.upper()} {path}"
    op_id = op.get("operationId")
    if not isinstance(op_id, str) or not IDENT.match(op_id):
        fail(where, f"operationId {op_id!r} is not an identifier")
    headers, path_params, query = [], [], []
    for param in op.get("parameters") or []:
        place, name = param.get("in"), param.get("name")
        if place == "header":
            source = param.get("x-lastdb-header-source")
            if source not in HEADER_SOURCES:
                fail(where, f"header {name} has x-lastdb-header-source {source!r}")
            option = header_option(name) if source == "caller" else None
            headers.append({
                "name": name,
                "required": bool(param.get("required")),
                "source": source,
                "ts_option": camel("_".join(option)) if option else None,
                "rust_option": "_".join(option) if option else None,
            })
        elif place == "path":
            path_params.append(name)
        elif place == "query":
            query.append({"name": name, "required": bool(param.get("required")), "schema": param.get("schema") or {}})
        else:
            fail(where, f"unsupported parameter location {place!r}")
    if [p for p in re.findall(r"\{([A-Za-z_]+)\}", path)] != path_params:
        fail(where, "path parameters differ from the path template")
    body = op.get("requestBody")
    if body is not None and query:
        fail(where, "both a body and query parameters")
    if body is not None:
        try:
            request = ref_name(body["content"]["application/json"]["schema"]["$ref"], where)
        except (KeyError, TypeError):
            fail(where, "requestBody has no JSON schema $ref")
        kind = "json" if body.get("required") else "optional_json"
    elif query:
        kind, request = "query", None
    else:
        kind, request = "none", None
    rust_request = op.get("x-lastdb-request")
    if kind == "none" and rust_request is not None:
        fail(where, "x-lastdb-request on a route without a request")
    if kind in ("json", "optional_json") and rust_request != request:
        fail(where, f"x-lastdb-request {rust_request!r} differs from the request body {request!r}")
    if kind == "query" and not (isinstance(rust_request, str) and IDENT.match(rust_request)):
        fail(where, "a query route needs x-lastdb-request")
    reply = op.get("x-lastdb-reply")
    if not (isinstance(reply, str) and reply in schemas):
        fail(where, f"x-lastdb-reply {reply!r} is not a schema")
    responses = success_responses(op, where)
    for name in [request, *responses.values()]:
        if name is not None and name not in schemas:
            fail(where, f"{name} is not a schema")
    batch = op.get("x-lastdb-batch-limit")
    if batch is not None:
        batch = batch_model(batch, request, responses, schemas, where)
    item_retry = item_retry_model(op.get("x-lastdb-item-retry"), kind, batch, reply, schemas, where)
    actions = action_model(op, where, schemas, op_id)
    return {
        "id": op_id,
        "ts_name": op_id,
        "rust_name": snake(op_id),
        "const_name": snake(op_id).upper(),
        "method": method.upper(),
        "path": path,
        "surface": surface,
        "summary": " ".join((op.get("summary") or "").split()),
        "body": kind,
        "request": request,
        "rust_request": rust_request,
        "query": query,
        "reply": reply,
        "responses": responses,
        "errors": [code for code in op["responses"] if not code.startswith("2")],
        "headers": headers,
        "path_params": path_params,
        "batch": batch,
        "item_retry": item_retry,
        "actions": actions,
    }


def batch_model(batch, request, responses, schemas, where):
    if not isinstance(batch, dict):
        fail(where, "x-lastdb-batch-limit is not an object")
    field, reply_field, limit = batch.get("field"), batch.get("reply_field"), batch.get("limit")
    if not (isinstance(field, str) and isinstance(reply_field, str) and isinstance(limit, int) and limit > 0):
        fail(where, "x-lastdb-batch-limit needs field, reply_field and a positive limit")
    props = (schemas.get(request) or {}).get("properties") or {}
    if (props.get(field) or {}).get("type") != "array":
        fail(where, f"the request {request} has no list field {field}")
    found = [
        (status, name) for status, name in responses.items()
        if ((schemas.get(name) or {}).get("properties") or {}).get(reply_field, {}).get("type") == "array"
    ]
    if len(found) != 1:
        fail(where, f"exactly one success response must hold the list {reply_field}")
    status, name = found[0]
    sum_field = batch.get("sum_field")
    if sum_field is not None and sum_field not in ((schemas.get(name) or {}).get("properties") or {}):
        fail(where, f"the reply {name} has no field {sum_field}")
    split = batch.get("split")
    if not isinstance(split, bool):
        fail(where, "x-lastdb-batch-limit needs split true or false")
    return {
        "split": split,
        "sum_field": sum_field,
        "field": field,
        "reply_field": reply_field,
        "limit": limit,
        "constant": batch.get("constant") or "",
        "status": status,
        "schema": name,
    }


def item_retry_model(flag, kind, batch, reply, schemas, where):
    """`x-lastdb-item-retry`: after a reply, the client sends again only the list items whose
    result is an `ErrorEnvelope` with a retryable code. Absent is false."""
    if flag is None or flag is False:
        return False
    if flag is not True:
        fail(where, "x-lastdb-item-retry must be true or absent")
    if kind != "json" or batch is None:
        fail(where, "x-lastdb-item-retry needs a JSON body and x-lastdb-batch-limit")
    if batch["schema"] != reply:
        fail(where, "x-lastdb-item-retry needs the list reply to be the reply type")
    items = ((schemas.get(reply) or {}).get("properties") or {}).get(batch["reply_field"], {}).get("items") or {}
    item = ref_name(items.get("$ref"), f"{where} {batch['reply_field']} items")
    branches = (schemas.get(item) or {}).get("oneOf") or []
    if REF_PREFIX + "ErrorEnvelope" not in [branch.get("$ref") for branch in branches]:
        fail(where, f"x-lastdb-item-retry needs {item} to be a oneOf with an ErrorEnvelope branch")
    return True


def action_model(op, where, schemas, op_id):
    requests = op.get("x-lastdb-action-requests")
    replies = op.get("x-lastdb-action-replies")
    if requests is None and replies is None:
        return []
    if not isinstance(requests, dict) or not isinstance(replies, dict) or list(requests) != list(replies):
        fail(where, "x-lastdb-action-requests and x-lastdb-action-replies must name the same actions")
    actions = []
    for action in requests:
        request = ref_name((requests[action] or {}).get("$ref"), f"{where} {action}")
        reply = ref_name((replies[action] or {}).get("$ref"), f"{where} {action}")
        for name in (request, reply):
            if name not in schemas:
                fail(where, f"action {action}: {name} is not a schema")
        actions.append({
            "action": action,
            "request": request,
            "reply": reply,
            "ts_name": f"{op_id}{pascal(action)}Action",
            "rust_name": f"{snake(op_id)}_{snake(action)}_action",
        })
    return actions


def build(app, owner):
    """The whole SDK model of the two documents."""
    version = (app.get("info") or {}).get("version")
    if not str(version).isdigit() or int(version) != app.get("x-lastdb-app-api-version"):
        fail("info.version", "the app document must carry x-lastdb-app-api-version as its decimal version")
    owner_version = (owner.get("info") or {}).get("version")
    if not str(owner_version).isdigit():
        fail("info.version", "missing numeric owner API version")
    sdk_replies.check_tolerant_replies(app, APP_API, fail)
    sdk_replies.check_tolerant_replies(owner, OWNER_API, fail)
    schemas = merged_schemas(app, owner)
    operations = []
    for doc, surface in ((app, "app"), (owner, "owner")):
        for path, item in (doc.get("paths") or {}).items():
            for method in METHODS:
                if method in item:
                    operations.append(operation(doc, surface, method, path, item[method], schemas))
    names = ({}, {})
    for op in operations:
        for pair in [(op["ts_name"], op["rust_name"])] + [(a["ts_name"], a["rust_name"]) for a in op["actions"]]:
            for seen, name in zip(names, pair):
                if name in seen:
                    fail(name, f"two methods have this name ({seen[name]} and {op['id']})")
                seen[name] = op["id"]
    caller = {}
    for op in operations:
        for header in op["headers"]:
            if header["source"] == "caller":
                caller.setdefault(header["name"], (header["ts_option"], header["rust_option"]))
    return {
        "owner_version": int(owner_version),
        "app_api_version": app.get("x-lastdb-app-api-version"),
        "limits": app.get("x-lastdb-limits") or {},
        "max_body_bytes": app.get("x-lastdb-app-socket-max-body-bytes"),
        "launch_environment": list((app.get("x-lastdb-launcher-environment") or {}).keys()),
        "socket": socket_rule(app, owner),
        "errors": {**error_model(schemas), "statuses": app["x-lastdb-error-http-status"]},
        "schemas": schemas,
        "operations": operations,
        "caller_headers": [
            {"name": name, "ts_option": ts, "rust_option": rust} for name, (ts, rust) in caller.items()
        ],
    }


def method_names(model):
    """Every client method, as (TypeScript name, Rust name), in model order."""
    out = []
    for op in model["operations"]:
        out.append((op["ts_name"], op["rust_name"]))
        out.extend((a["ts_name"], a["rust_name"]) for a in op["actions"])
    return out


def write_outputs(tag, outputs, out=None):
    """Write the outputs under the repository, or under `out` when given. Returns an exit code."""
    for rel, text in outputs.items():
        path = (Path(out) if out else ROOT) / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        print(f"{tag}: wrote {rel}")
    return 0
