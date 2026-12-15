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


# The owner API version of the pre-freeze batch, whose builds take a declaration as a `fields` map.
# A build that reports a lower owner API version (`GET /api/version` `api_version`) takes the old
# list form. Only proof tooling that speaks to such a released build sends that form.
MAP_DECLARATION_API = 2


def reported_api_version(socket):
    """The owner API version a build reports, read without the contract under test."""
    status, raw, _, _, _ = send_unix_request(socket, "GET", "/api/version", None,
                                             {"X-LastDB-Client": "previous-build"}, timeout=60,
                                             contract_check=False)
    if status != 200:
        raise RuntimeError(f"/api/version: HTTP {status}: {raw[:300]!r}")
    version = json.loads(raw).get("api_version")
    if type(version) is not int:
        raise RuntimeError(f"/api/version names no api_version: {raw[:300]!r}")
    return version


def takes_list_form(socket):
    """Whether the build behind `socket` predates the `fields` map declaration."""
    return reported_api_version(socket) < MAP_DECLARATION_API


# Each member of a declared field and the per-field map of the old list form that carries it.
OLD_FIELD_MAPS = {"type": "field_types", "key": "field_keys", "description": "field_descriptions",
                  "classifications": "field_classifications", "interest_category": "field_interest_categories",
                  "version": "field_versions"}


def old_list_form(schema):
    """A declaration in the list form of a build from before the `fields` map: `schema_type`, a
    `fields` list, and one map per field member (`field_types`, `field_keys`, ...). This contract
    no longer has that form, so only an unchecked exchange with a previous build sends it."""
    fields = schema["fields"]
    old = {k: v for k, v in schema.items() if k != "fields"}
    old["schema_type"] = "HashRange" if schema["record_keys"]["primary"]["kind"] == "hash_range" else "Hash"
    old["fields"] = list(fields)
    for member, old_name in OLD_FIELD_MAPS.items():
        values = {name: field[member] for name, field in fields.items() if member in field}
        if values:
            old[old_name] = values
    return old


def previous_build(device):
    """Mark the node of `device` as a previous build: its exchanges are read unchecked."""
    device.node.__class__ = PreviousBuildNode
    return device
