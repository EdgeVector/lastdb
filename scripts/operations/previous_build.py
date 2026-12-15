"""A node of a published build that predates the contract under test.

The contract in `scripts/lib/lastdb_contract.py` describes the build under test. A previous
build (the newest nightly, the stable release) answers with the shapes of its own commit: a reply
may carry fields that this contract removed. The proof reads only the fields it needs from those
replies, so an exchange with a previous build is not checked against this contract. Every exchange
with the build under test still is.
"""
import json
from pathlib import Path
import sys
from urllib.parse import quote

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
import app_namespace  # noqa: E402
from benchmarks.node import Node  # noqa: E402
from harness import send_unix_request  # noqa: E402


class PreviousBuildNode(Node):
    """A `Node` whose requests and replies are not checked against the contract under test."""

    contract_bound = False

    def _exchange(self, path, body=None, receipt=False, request_id=None, transport=None, timeout=60,
                  method=None, check=True):
        method = method or ("GET" if body is None else "POST")
        if isinstance(body, (bytes, bytearray)):
            body = json.loads(body)
        body = app_namespace.previous_form(path, body, self.app_api_version)
        path = self.wire_path(path)
        headers = {"Content-Type": "application/json", "X-LastDB-Client": "github-benchmark"}
        if request_id is not None:
            headers["X-LastDB-Request-Id"] = request_id
        if receipt:
            headers["x-lastdb-read-receipt"] = "true"
        status, raw, _, elapsed, request_bytes = send_unix_request(
            self.socket, method, path, body, headers, timeout=timeout, contract_check=False)
        if transport is not None:
            transport.update(request_body_bytes=request_bytes, response_body_bytes=len(raw), rpc_count=1,
                             response_status=status, latency_ms=elapsed)
        try:
            result = json.loads(raw)
        except json.JSONDecodeError as error:
            raise RuntimeError(f"{path}: HTTP {status} returned non-JSON: {raw[:600]!r}") from error
        if status != 200:
            error = RuntimeError(f"{path}: HTTP {status}: {raw[:600]!r}")
            error.status = status
            raise error
        return result, elapsed, None


def takes_list_form(socket):
    """Whether the build behind `socket` predates the `fields` map declaration: an app API version
    below the pre-freeze batch, as that build reports it."""
    status, raw, _, _, _ = send_unix_request(socket, "GET", "/api/version", None,
                                             {"X-LastDB-Client": "previous-build"}, timeout=60,
                                             contract_check=False)
    if status != 200:
        raise RuntimeError(f"/api/version: HTTP {status}: {raw[:300]!r}")
    version = json.loads(raw).get("app_api_version")
    if type(version) is not int:
        raise RuntimeError(f"/api/version names no app_api_version: {raw[:300]!r}")
    return version < app_namespace.BATCH_APP_API


# The owner API version whose schema and store routes name a database in the `database` member of the
# body (POST) or the `database` query parameter (GET). A build that reports a lower owner API version
# names it in the path, `/api/databases/<database>/<route>`. Only proof tooling that speaks to such a
# released build sends that form.
DATABASE_MEMBER_API = 2


def database_route(node, method, path, database, body=None):
    """(path, body) of owner schema or store route `path` on `database`; None is the default database.
    A GET names the database in its query string and a POST in its body. A previous build (an
    unchecked `PreviousBuildNode`) of an older owner API names it in the path."""
    if database is None:
        return path, body
    if not getattr(node, "contract_bound", True) and reported_api_version(node.socket) < DATABASE_MEMBER_API:
        return path.replace("/api/", f"/api/databases/{database}/", 1), body
    if method == "GET":
        return f"{path}{'&' if '?' in path else '?'}database={quote(database, safe='')}", body
    return path, {**(body or {}), "database": database}


# Each member of a declared field and the per-field map of the old list form that carries it.
OLD_FIELD_MAPS = {"type": "field_types", "key": "field_keys", "description": "field_descriptions",
                  "classifications": "field_classifications", "interest_category": "field_interest_categories",
                  "version": "field_versions"}


# The snake_case field type names of this contract and the PascalCase names an older build reads.
OLD_TYPE_NAMES = {"string": "String", "integer": "Integer", "float": "Float", "number": "Number",
                  "boolean": "Boolean", "null": "Null", "any": "Any", "date": "Date", "date_time": "DateTime",
                  "array": "Array", "map": "Map", "object": "Object", "one_of": "OneOf"}


def old_type(field_type):
    """A field type with the PascalCase names of a build from before the snake_case type names."""
    if isinstance(field_type, str):
        return OLD_TYPE_NAMES[field_type]
    (name, inner), = field_type.items()
    if name == "object":
        inner = {member: old_type(value) for member, value in inner.items()}
    elif name == "one_of":
        inner = [old_type(variant) for variant in inner]
    else:
        inner = old_type(inner)
    return {OLD_TYPE_NAMES[name]: inner}


def old_list_form(schema):
    """A declaration in the list form of a build from before the `fields` map: `schema_type`, a
    `fields` list, one map per field member (`field_types`, `field_keys`, ...), and PascalCase type
    names. This contract no longer has that form, so only an unchecked exchange with a previous
    build sends it."""
    fields = schema["fields"]
    old = {k: v for k, v in schema.items() if k != "fields"}
    primary = dict(schema["record_keys"]["primary"])
    if "range_type" in primary:
        primary["range_type"] = old_type(primary["range_type"])
    old["record_keys"] = {**schema["record_keys"], "primary": primary}
    old["schema_type"] = "HashRange" if primary["kind"] == "hash_range" else "Hash"
    old["fields"] = list(fields)
    for member, old_name in OLD_FIELD_MAPS.items():
        values = {name: field[member] for name, field in fields.items() if member in field}
        if member == "type":
            values = {name: old_type(value) for name, value in values.items()}
        if values:
            old[old_name] = values
    return old


def previous_build(device):
    """Mark the node of `device` as a previous build: its exchanges are read unchecked."""
    device.node.__class__ = PreviousBuildNode
    return device
