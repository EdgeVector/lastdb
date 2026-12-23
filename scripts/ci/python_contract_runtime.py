"""Strict LastDB app and owner API contract for CI scripts.

A request object is closed: an unknown field is refused. A reply object is open
in the contract (additionalProperties true), so a script reads what this build
sends and ignores a member it does not name. Build
request bodies with the builders here, send them with `call` or `exchange`,
and read replies that `check_reply` has validated. Every refusal is an
ErrorEnvelope `{error: {code, message, ...}}`; `call` raises it as `ApiError`.

This file is the runtime template that scripts/ci/python_contract.py copies
into scripts/lib/lastdb_contract_generated.py after the generated data.
Scripts import it as `lastdb_contract`, which regenerates it when stale.
"""

import json
import math
import os
import re
import urllib.parse

# The speed benchmark measures the node, so it sets LASTDB_CONTRACT_CHECKS=off: validating each
# 128-record request and reply in Python inside the timed span measured the checker. Every other
# script checks every exchange.
CHECKS = os.environ.get("LASTDB_CONTRACT_CHECKS", "on") != "off"

# --- generated data ---

class ContractError(ValueError):
    """A request or reply that does not match the contract."""

class ApiError(RuntimeError):
    """A refusal reply: HTTP status >= 400 with a valid ErrorEnvelope body."""

    def __init__(self, operation_id, status, envelope):
        error = envelope["error"]
        self.operation_id, self.status, self.envelope = operation_id, status, envelope
        self.code, self.message, self.detail = error["code"], error["message"], error.get("detail")
        super().__init__(f"{operation_id}: HTTP {status} {self.code}: {self.message}")

def validate(schema, value, path="$"):
    """Return value when it matches schema (a component name or a schema); raise ContractError."""
    if not CHECKS:
        return value
    problem = mismatch(SCHEMAS[schema] if isinstance(schema, str) else schema, value, path)
    if problem:
        raise ContractError(problem)
    return value

def mismatch(schema, value, path="$"):
    """The first mismatch as text, or None when value matches schema."""
    if isinstance(value, float) and not math.isfinite(value):
        return f"{path}: number is not finite"
    if schema is True:
        return None
    if schema is False:
        return f"{path}: no value is allowed here"
    if "$ref" in schema:
        return mismatch(SCHEMAS[schema["$ref"].rsplit("/", 1)[1]], value, path)
    if value is None and schema.get("nullable"):
        return None
    if "not" in schema and mismatch(schema["not"], value, path) is None:
        return f"{path}: matches an excluded schema"
    for branch in schema.get("allOf", []):
        problem = mismatch(branch, value, path)
        if problem:
            return problem
    if "oneOf" in schema or "anyOf" in schema:
        found = _union(schema, value, path)
        if found:
            return found
    if "const" in schema and not _same(value, schema["const"]):
        return f"{path}: {value!r} is not {schema['const']!r}"
    if "enum" in schema and not any(_same(value, option) for option in schema["enum"]):
        return f"{path}: {value!r} is not one of {schema['enum']}"
    if "type" in schema:
        names = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_is(name, value) for name in names):
            return f"{path}: expected {' or '.join(names)}, got {_kind(value)}"
    if isinstance(value, str):
        return _string(schema, value, path)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            return f"{path}: {value} is below {schema['minimum']}"
        if "maximum" in schema and value > schema["maximum"]:
            return f"{path}: {value} is above {schema['maximum']}"
    if isinstance(value, list):
        return _array(schema, value, path)
    if isinstance(value, dict):
        return _object(schema, value, path)
    return None

def _union(schema, value, path):
    branches = schema.get("oneOf") or schema.get("anyOf")
    problems = [mismatch(branch, value, path) for branch in branches]
    matched = problems.count(None)
    if matched == 0:
        return f"{path}: matches no alternative ({'; '.join(problems)})"
    if matched > 1 and "oneOf" in schema:
        return f"{path}: matches {matched} alternatives, oneOf needs exactly one"
    return None

def _string(schema, value, path):
    if len(value) < schema.get("minLength", 0):
        return f"{path}: shorter than {schema['minLength']}"
    if "maxLength" in schema and len(value) > schema["maxLength"]:
        return f"{path}: longer than {schema['maxLength']}"
    if "pattern" in schema and not re.search(schema["pattern"], value):
        return f"{path}: does not match {schema['pattern']}"
    return None

def _array(schema, value, path):
    if len(value) < schema.get("minItems", 0):
        return f"{path}: has {len(value)} items, minimum is {schema['minItems']}"
    if "maxItems" in schema and len(value) > schema["maxItems"]:
        return f"{path}: has {len(value)} items, maximum is {schema['maxItems']}"
    if schema.get("uniqueItems") and len({json.dumps(v, sort_keys=True) for v in value}) != len(value):
        return f"{path}: items are not unique"
    for index, item in enumerate(value):
        found = mismatch(schema.get("items", True), item, f"{path}[{index}]")
        if found:
            return found
    return None

def _object(schema, value, path):
    props = schema.get("properties", {})
    # A schema that lists properties and says nothing about others is closed.
    extra = schema.get("additionalProperties", False if "properties" in schema else True)
    for name in schema.get("required", []):
        if name not in value:
            return f"{path}: missing required field {name}"
    if len(value) < schema.get("minProperties", 0):
        return f"{path}: has fewer than {schema['minProperties']} fields"
    if "maxProperties" in schema and len(value) > schema["maxProperties"]:
        return f"{path}: has more than {schema['maxProperties']} fields"
    for name, item in value.items():
        sub = props.get(name, extra)
        if sub is False:
            return f"{path}: unknown field {name}"
        found = mismatch(sub, item, f"{path}.{name}")
        if found:
            return found
    return None

def _is(name, value):
    if name == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if name == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    return _kind(value) == name

def _kind(value):
    for kind, types in (("null", type(None)), ("boolean", bool), ("integer", int), ("number", float),
                        ("string", str), ("array", list), ("object", dict)):
        if isinstance(value, types):
            return kind
    return type(value).__name__

def _same(value, expected):
    if isinstance(value, bool) or isinstance(expected, bool):
        return isinstance(value, bool) and isinstance(expected, bool) and value is expected
    numeric = isinstance(value, (int, float)) and isinstance(expected, (int, float))
    return (numeric or type(value) is type(expected)) and value == expected

def _json_loads(raw):
    def reject(value):
        raise ValueError(f"non-finite JSON number {value}")
    return json.loads(raw, parse_constant=reject)

def _check_batch(operation_id, status, reply, request):
    meta = route(operation_id).get("batch_limit")
    if not CHECKS or not meta or status >= 400:
        return
    submitted = request.get(meta["field"]) if isinstance(request, dict) else None
    if not isinstance(submitted, list) or not submitted:
        raise ContractError(f"{operation_id}: missing submitted batch for reply")
    if isinstance(reply, dict) and meta["reply_field"] in reply:
        values = reply[meta["reply_field"]]
        if len(values) != len(submitted):
            raise ContractError(f"{operation_id}: reply count does not match submitted {meta['field']}")
        total = meta.get("sum_field")
        if total and reply.get(total) != len(submitted):
            raise ContractError(f"{operation_id}: {total} does not match submitted {meta['field']}")
    if isinstance(reply, dict) and reply.get("status") == "pending":
        if len(submitted) != 1 or any(name in submitted[0] for name in ("file", "inline_file")):
            raise ContractError(f"{operation_id}: pending reply requires one mutation without a file")

def route(operation_id):
    if operation_id not in ROUTES:
        raise ContractError(f"no operation {operation_id!r} in the contract")
    return ROUTES[operation_id]

def check_request(operation_id, body):
    """Validate a request body for one operation. Return the body."""
    entry = route(operation_id)
    if body is None:
        if entry["request_required"]:
            raise ContractError(f"{operation_id}: a request body is required")
        return body
    if entry["request"] is None:
        raise ContractError(f"{operation_id}: takes no request body")
    if isinstance(body, (bytes, bytearray, str)):
        try:
            body = _json_loads(body)
        except ValueError as error:
            raise ContractError(f"{operation_id}: invalid request JSON") from error
    return validate(entry["request"], body, f"{operation_id} request")

def reply_schema(operation_id, status, request=None):
    """The component name of the reply to one status, or of one action's reply."""
    entry = route(operation_id)
    replies = entry["replies"]
    name = replies.get(str(status), replies.get("default") if 400 <= status < 600 else None)
    if name is None:
        raise ContractError(f"{operation_id}: status {status} is not in the contract")
    action = request.get("action") if isinstance(request, dict) else None
    if status < 400 and entry["action_replies"]:
        if action not in entry["action_replies"]:
            raise ContractError(f"{operation_id}: no reply type for action {action!r}")
        name = entry["action_replies"][action]
    return name

def check_error_status(status, reply, where):
    """Check a whole-request refusal. Read-list item errors keep the list status."""
    validate("ErrorEnvelope", reply, where)
    if CHECKS and ERROR_HTTP_STATUS[reply["error"]["code"]] != status:
        raise ContractError(f"{where}: error code does not match HTTP {status}")
    return reply

def check_reply(operation_id, status, reply, request=None):
    """Validate a decoded reply against its status (and action). Return the reply."""
    schema = reply_schema(operation_id, status, request)
    where = f"{operation_id} {status} reply"
    if schema == "ErrorEnvelope":
        checked = check_error_status(status, reply, where)
        # This operational client checks the matching producer. The SDK fallback
        # for future codes must not admit owner-only statuses on an app route.
        entry = route(operation_id)
        if CHECKS and entry["surface"] == "app" and str(status) not in entry["replies"]:
            raise ContractError(f"{where}: undeclared app refusal")
    else:
        checked = validate(schema, reply, where)
    _check_batch(operation_id, status, checked, request)
    return checked

def check_outgoing(method, path, request, headers=None):
    """Validate the actual target, declared headers and payload before opening a socket."""
    operation_id = operation_for(method, path)
    check_headers(operation_id, headers)
    return operation_id, check_request(operation_id, request)

def decode_reply(operation_id, request, status, raw):
    try:
        reply = _json_loads(raw)
    except ValueError as error:
        raise ContractError(f"{operation_id}: HTTP {status} reply is not JSON") from error
    return check_reply(operation_id, status, reply, request)

def check_exchange(method, path, request, status, raw):
    """Validate an exchange captured by a caller. Deliberate refusals use check_refusal."""
    operation_id, decoded = check_outgoing(method, path, request)
    return decode_reply(operation_id, decoded, status, raw)

def check_refusal(method, path, status, raw):
    """Check the reply to a request that breaks the contract on purpose. Return the decoded reply.

    This is the one path for a proof that shows the node refuses a malformed
    body (a read with no key, an unknown field, a missing field). The request
    is not checked; the node must refuse it at an error status with an
    ErrorEnvelope.
    """
    try:
        reply = _json_loads(raw)
    except ValueError as error:
        raise ContractError(f"{method} {path}: HTTP {status} reply is not JSON: {raw[:200]!r}") from error
    if status < 400:
        raise ContractError(f"{method} {path}: a request that breaks the contract was accepted with HTTP {status}")
    try:
        operation = operation_for(method, path, check_target=False)
    except ContractError:
        # Unknown paths and methods have no operation-specific reply table.
        operation = None
    if operation is not None:
        return check_reply(operation, status, reply)
    return check_error_status(status, reply, f"{method} {path} {status} reply")

def exchange(socket_path, operation_id, request=None, path_params=None, *, query=None, headers=None,
             timeout=30, check=True):
    """Send one call; return (status, reply, reply_headers) without raising on a refusal.

    The request is validated before it is sent unless check is false: then the
    body breaks the contract on purpose and the node must refuse it with an
    ErrorEnvelope (check_refusal). The reply is always validated.
    """
    from harness import send_unix_request

    entry = route(operation_id)
    if check:
        decoded = check_request(operation_id, request)
    check_headers(operation_id, headers)
    sent = dict(headers or {})
    if request is not None and not any(key.lower() == "content-type" for key in sent):
        sent["Content-Type"] = "application/json"
    payload = request.encode("utf-8") if isinstance(request, str) else request
    status, raw, reply_headers, _elapsed, _size = send_unix_request(
        socket_path, entry["method"], url(operation_id, path_params, query), payload, sent, timeout=timeout,
        contract_check=False, unchecked=not check)
    # The transport has already validated an intentional refusal.
    reply = decode_reply(operation_id, decoded, status, raw) if check else _json_loads(raw)
    return status, reply, reply_headers

def call(socket_path, operation_id, request=None, path_params=None, **options):
    """Send one call and return the validated reply. A refusal raises ApiError."""
    status, reply, _headers = exchange(socket_path, operation_id, request, path_params, **options)
    if status >= 400:
        raise ApiError(operation_id, status, reply)
    return reply

def build(component, **fields):
    """One request object of a component type. A None field is omitted."""
    return validate(component, {name: value for name, value in fields.items() if value is not None})

def key(hash, range=None):
    """A request key. hash is required; range is omitted when empty."""
    if not isinstance(hash, str):
        raise ContractError(f"key hash must be a string, got {_kind(hash)}")
    return build("KeyInput", hash=hash, range=range or None)

def read_by_key(schema, key_input, **options):
    return build("ReadByKey", kind="key", schema=schema, key=key_input, **options)

def read_by_range(schema, range_input, **options):
    return build("ReadByRange", kind="range", schema=schema, range=range_input, **options)

def read_key_list(schema, **options):
    return build("ReadKeyList", kind="key_list", schema=schema, **options)

def read_request(reads):
    return validate("ReadRequest", {"reads": list(reads)})

def _with_database(item, database):
    """A mutation keeps the `database` it was built with beside it; write_request lifts it to the
    request, which names one database for every mutation."""
    if database is not None:
        item["database"] = database
    return item

def write_create(schema, key_input, record, database=None, **options):
    return _with_database(
        build("WriteCreate", schema=schema, op="create", key=key_input, record=record, **options), database)

def write_replace(schema, key_input, record, revision, database=None, **options):
    return _with_database(
        build("WriteReplace", schema=schema, op="replace", key=key_input, record=record,
              revision=revision, **options), database)

def write_delete(schema, key_input, revision, database=None, **options):
    return _with_database(
        build("WriteDelete", schema=schema, op="delete", key=key_input, revision=revision, **options), database)

def write_request(mutations, database=None):
    """The write request. A mutation built with `database=` gives the request its database; every
    mutation of one write names the same one."""
    items = [dict(item) for item in mutations]
    named = {item.pop("database") for item in items if "database" in item}
    if database is not None:
        named.add(database)
    if len(named) > 1:
        raise ContractError(f"one write names one database, got {sorted(named)}")
    return build("WriteRequest", database=next(iter(named), None), mutations=items)

def action_request(operation_id, action, **fields):
    """One request of an action-tagged route (databases, mailbox). A None field is omitted."""
    entry = route(operation_id)
    if action not in entry["action_replies"]:
        raise ContractError(f"{operation_id}: unknown action {action!r}")
    body = {"action": action, **{name: value for name, value in fields.items() if value is not None}}
    return validate(entry["request"], body, f"{operation_id} {action} request")

def declared_schema(name, record_keys, field_types, descriptions=None, field_keys=None, versions=None, **extra):
    """A DatabasesSchema: `fields` maps each name to {type, key?, description?, version?}.

    `field_types` maps a field to its type; `descriptions`, `field_keys` and `versions` map a
    field to its description, its key mark and its canonical field version."""
    fields = {}
    for field, field_type in field_types.items():
        entry = {"type": field_type}
        if field_keys and field in field_keys:
            entry["key"] = field_keys[field]
        if descriptions and field in descriptions:
            entry["description"] = descriptions[field]
        if versions and field in versions:
            entry["version"] = versions[field]
        fields[field] = entry
    return validate("DatabasesSchema", {"name": name, "record_keys": record_keys, "fields": fields, **extra})

def limit(component, field, keyword):
    """A numeric bound from the contract, for example limit("ReadRequest", "reads", "maxItems")."""
    return SCHEMAS[component]["properties"][field][keyword]
