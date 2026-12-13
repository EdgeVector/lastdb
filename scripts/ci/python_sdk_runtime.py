"""Runtime source for the generated synchronous Python app client."""

from __future__ import annotations

import http.client
import json
import os
import re
import socket
from pathlib import Path
from typing import Any, Literal, Mapping, NotRequired, TypedDict
from urllib.parse import quote, urlencode

# --- generated contract data ---

# --- generated type declarations ---


class ContractError(ValueError):
    """A request or reply does not match the generated app contract."""


class TransportError(RuntimeError):
    """The Unix socket could not complete the HTTP exchange."""


class ApiError(RuntimeError):
    """The node refused an app request."""

    def __init__(self, operation_id: str, status: int, envelope: Any):
        self.operation_id = operation_id
        self.status = status
        self.envelope = envelope
        error = envelope.get("error", {}) if isinstance(envelope, dict) else {}
        self.code = error.get("code")
        self.message = error.get("message", "request refused")
        super().__init__(f"{operation_id}: HTTP {status} {self.code}: {self.message}")


def _mismatch(schema: Any, value: Any, where: str) -> str | None:
    if schema is True:
        return None
    if schema is False:
        return f"{where}: no value is allowed here"
    if "$ref" in schema:
        return _mismatch(SCHEMAS[schema["$ref"].rsplit("/", 1)[1]], value, where)
    if value is None and schema.get("nullable"):
        return None
    branches = schema.get("oneOf") or schema.get("anyOf")
    if branches:
        problems = [_mismatch(branch, value, where) for branch in branches]
        matches = problems.count(None)
        if not matches or ("oneOf" in schema and matches != 1):
            return f"{where}: does not match the required alternatives"
    if "const" in schema and value != schema["const"]:
        return f"{where}: value is not {schema['const']!r}"
    if "enum" in schema and value not in schema["enum"]:
        return f"{where}: value is not one of {schema['enum']!r}"
    kind = schema.get("type")
    kinds = kind if isinstance(kind, list) else [kind]
    if kind and not any(_is_type(item, value) for item in kinds):
        return f"{where}: expected {kind}, got {type(value).__name__}"
    if isinstance(value, dict):
        for name in schema.get("required", []):
            if name not in value:
                return f"{where}: missing required field {name}"
        properties = schema.get("properties", {})
        extra = schema.get("additionalProperties", False if "properties" in schema else True)
        for name, item in value.items():
            child = properties.get(name, extra)
            if child is False:
                return f"{where}: unknown field {name}"
            problem = _mismatch(child, item, f"{where}.{name}")
            if problem:
                return problem
        if len(value) < schema.get("minProperties", 0):
            return f"{where}: too few fields"
        if "maxProperties" in schema and len(value) > schema["maxProperties"]:
            return f"{where}: too many fields"
    elif isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            return f"{where}: too few items"
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            return f"{where}: too many items"
        if schema.get("uniqueItems") and len({json.dumps(item, sort_keys=True) for item in value}) != len(value):
            return f"{where}: items must be unique"
        for index, item in enumerate(value):
            problem = _mismatch(schema.get("items", True), item, f"{where}[{index}]")
            if problem:
                return problem
    elif isinstance(value, str):
        if len(value) < schema.get("minLength", 0) or len(value) > schema.get("maxLength", len(value)):
            return f"{where}: string length is outside the contract"
        if "pattern" in schema and not re.search(schema["pattern"], value):
            return f"{where}: string does not match {schema['pattern']}"
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            return f"{where}: value is below {schema['minimum']}"
        if "maximum" in schema and value > schema["maximum"]:
            return f"{where}: value is above {schema['maximum']}"
    return None


def _is_type(kind: str, value: Any) -> bool:
    if kind == "object":
        return isinstance(value, dict)
    if kind == "array":
        return isinstance(value, list)
    if kind == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if kind == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    return {"string": str, "boolean": bool, "null": type(None)}.get(kind) is type(value)


# contract-raw: generated SDK binds contract operation ids and validates request/reply schemas.
class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = socket_path

    def connect(self) -> None:
        # contract-raw: generated SDK sends only the validated operation selected by id.
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        try:
            self.sock.connect(self.socket_path)
        except OSError:
            self.sock.close()
            self.sock = None
            raise


class LastDbClient:
    """Synchronous client with an operation-id API; it never accepts raw app paths."""

    def __init__(self, *, socket_path: str | None = None, app_id: str | None = None,
                 timeout: float = 30.0, validate: bool = True):
        env = os.environ
        path = socket_path or env.get(SOCKET_RULE["path_env"])
        home = env.get(SOCKET_RULE["home_env"])
        if not path:
            path = str(Path(home or (Path.home() / SOCKET_RULE["default_home"])) /
                       SOCKET_RULE["owner_socket"])
        self.socket_path = str(Path(path).expanduser())
        self.app_id = app_id or env.get(SOCKET_RULE["app_env"])
        self.timeout = timeout
        self.validate = validate

    def call(self, operation_id: str, request: Mapping[str, Any] | None = None, *,
             path_params: Mapping[str, str] | None = None,
             query: Mapping[str, Any] | None = None,
             headers: Mapping[str, str] | None = None) -> Any:
        route = ROUTES.get(operation_id)
        if route is None:
            raise ContractError(f"unknown app operation {operation_id!r}")
        body = dict(request) if request is not None else None
        if route["request_required"] and body is None:
            raise ContractError(f"{operation_id}: request body is required")
        if self.validate and route["request"] and body is not None:
            problem = _mismatch(SCHEMAS[route["request"]], body, f"{operation_id} request")
            if problem:
                raise ContractError(problem)
        path = route["path"]
        supplied_paths = set(path_params or {})
        missing_paths = set(route["path_params"]) - supplied_paths
        extra_paths = supplied_paths - set(route["path_params"])
        if missing_paths or extra_paths:
            raise ContractError(f"{operation_id}: path parameters missing={sorted(missing_paths)} extra={sorted(extra_paths)}")
        for name in route["path_params"]:
            if path_params is None or name not in path_params:
                raise ContractError(f"{operation_id}: missing path parameter {name}")
            path = path.replace("{" + name + "}", quote(str(path_params[name]), safe=""))
        if query:
            extra_query = set(query) - set(route["query_params"])
            if extra_query:
                raise ContractError(f"{operation_id}: unknown query parameters {sorted(extra_query)}")
            path += "?" + urlencode(query, doseq=True)
        sent_headers = {"Accept": "application/json"}
        if self.app_id:
            sent_headers["X-LastDB-App"] = self.app_id
        sent_headers.update(headers or {})
        payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        if payload is not None:
            sent_headers["Content-Type"] = "application/json"
        connection = _UnixConnection(self.socket_path, self.timeout)
        try:
            connection.request(route["method"], path, body=payload, headers=sent_headers)
            response = connection.getresponse()
            raw = response.read()
            status = response.status
        except (OSError, http.client.HTTPException) as error:
            raise TransportError(f"{route['method']} {path}: {error}") from error
        finally:
            connection.close()
        try:
            decoded = json.loads(raw) if raw else None
        except ValueError as error:
            raise ContractError(f"{operation_id}: HTTP {status} reply is not JSON") from error
        reply = route["replies"].get(str(status), route["replies"].get("default"))
        if status >= 400:
            if self.validate:
                problem = _mismatch(SCHEMAS["ErrorEnvelope"], decoded, f"{operation_id} refusal")
                if problem:
                    raise ContractError(problem)
            raise ApiError(operation_id, status, decoded)
        action = body.get("action") if isinstance(body, dict) else None
        if status < 400 and action in route["action_replies"]:
            reply = route["action_replies"][action]
        if status < 400 and reply is None:
            raise ContractError(f"{operation_id}: HTTP {status} is not a declared success response")
        if reply and self.validate:
            problem = _mismatch(SCHEMAS[reply], decoded, f"{operation_id} reply")
            if problem:
                raise ContractError(problem)
        return decoded

    def check_version(self) -> Any:
        reply = self.call("appVersion")
        actual = reply.get("app_api_version") if isinstance(reply, dict) else None
        if actual != APP_API_VERSION:
            raise ContractError(f"node app API version {actual!r} does not match client {APP_API_VERSION}")
        return reply


def connect(*, socket_path: str | None = None, app_id: str | None = None,
            timeout: float = 30.0, validate: bool = True) -> LastDbClient:
    return LastDbClient(socket_path=socket_path, app_id=app_id, timeout=timeout, validate=validate)
