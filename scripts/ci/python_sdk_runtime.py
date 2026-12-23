"""Runtime source for the generated synchronous Python app client."""

from __future__ import annotations

import http.client
import json
import math
import os
import re
import socket
from pathlib import Path
from typing import Any, Literal, Mapping, Optional, Sequence, TypedDict, Union
from urllib.parse import quote, urlencode

# --- generated contract data ---

# --- generated type declarations ---


class ContractError(ValueError):
    """A request or reply does not match the generated app contract."""


class TransportError(RuntimeError):
    """The Unix socket could not complete the HTTP exchange."""


class ApiError(RuntimeError):
    """The node refused an app request."""

    def __init__(self, operation_id: str, status: int, envelope: Any, retry_after: Optional[int]):
        self.operation_id = operation_id
        self.method = ROUTES[operation_id]["method"]
        self.path = ROUTES[operation_id]["path"]
        self.retry_after = retry_after
        self.status = status
        self.envelope = envelope
        error = envelope.get("error", {}) if isinstance(envelope, dict) else {}
        self.code = error.get("code")
        self.message = error.get("message", "request refused")
        super().__init__(f"{operation_id}: HTTP {status} {self.code}: {self.message}")

    @property
    def retryable(self) -> bool:
        """The same request can pass later: the refusal's own `retryable`, also for a code this
        client does not know."""
        error = self.envelope.get("error", {}) if isinstance(self.envelope, dict) else {}
        return error.get("retryable") is True

    @property
    def retry_after_ms(self) -> Optional[int]:
        """The wait the refusal names, else the Retry-After header, in milliseconds."""
        error = self.envelope.get("error", {}) if isinstance(self.envelope, dict) else {}
        wait = error.get("retry_after_ms")
        if isinstance(wait, int) and not isinstance(wait, bool):
            return wait
        return None if self.retry_after is None else self.retry_after * 1000


def _mismatch(schema: Any, value: Any, where: str, strict: bool = False) -> Optional[str]:
    """Allow unfamiliar values only in the shapes an open enum declares."""
    problem = _shape_mismatch(schema, value, where, strict)
    if not problem or strict or not isinstance(schema, dict) or schema.get("x-lastdb-open") is not True:
        return problem
    if schema.get("type") == "object":
        return problem  # Tagged replies already include a fallback branch.
    branches = schema.get("oneOf", [])
    types = {schema.get("type")} | {branch.get("type") for branch in branches}
    if isinstance(value, str) and "string" in types:
        return None
    if isinstance(value, dict) and len(value) == 1 and "object" in types:
        known = {name for branch in branches for name in branch.get("properties", {})}
        if next(iter(value)) not in known:
            return None
    return problem


def _shape_mismatch(schema: Any, value: Any, where: str, strict: bool) -> Optional[str]:
    if isinstance(value, float) and not math.isfinite(value):
        return f"{where}: number is not finite"
    if schema is SCHEMAS["FieldValues"] and isinstance(value, dict):
        problem = _record_problem(value, where)
        if problem:
            raise ContractError(problem)
        return None
    if schema is True:
        return None
    if schema is False:
        return f"{where}: no value is allowed here"
    if "$ref" in schema:
        return _mismatch(SCHEMAS[schema["$ref"].rsplit("/", 1)[1]], value, where, strict)
    if value is None and schema.get("nullable"):
        return None
    if "not" in schema and _mismatch(schema["not"], value, where, strict) is None:
        return f"{where}: matches an excluded schema"
    for branch in schema.get("allOf", []):
        problem = _mismatch(branch, value, where, strict)
        if problem:
            return problem
    branches = schema.get("oneOf") or schema.get("anyOf")
    if branches:
        problems = [_mismatch(branch, value, where, strict) for branch in branches]
        matches = problems.count(None)
        if not matches or ("oneOf" in schema and matches != 1):
            return f"{where}: does not match the required alternatives"
    if "const" in schema and not _same(value, schema["const"]):
        return f"{where}: value is not {schema['const']!r}"
    if "enum" in schema and not any(_same(value, item) for item in schema["enum"]):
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
            problem = _mismatch(child, item, f"{where}.{name}", strict)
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
            problem = _mismatch(schema.get("items", True), item, f"{where}[{index}]", strict)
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


def _same(value: Any, expected: Any) -> bool:
    if isinstance(value, bool) or isinstance(expected, bool):
        return isinstance(value, bool) and isinstance(expected, bool) and value is expected
    return value == expected


def _json_loads(raw: Any) -> Any:
    def reject(value: str) -> None:
        raise ValueError(f"non-finite JSON number {value}")
    return json.loads(raw, parse_constant=reject)


def _check_batch(route: Mapping[str, Any], request: Any, status: int, reply: Any, operation_id: str) -> None:
    meta = route.get("batch_limit")
    if not meta or status >= 400:
        return
    submitted = request.get(meta["field"]) if isinstance(request, dict) else None
    if not isinstance(submitted, list) or not submitted:
        raise ContractError(f"{operation_id}: missing submitted batch for reply")
    field = meta["reply_field"]
    if isinstance(reply, dict) and field in reply:
        if len(reply[field]) != len(submitted):
            raise ContractError(f"{operation_id}: reply {field} count does not match submitted {meta['field']}")
        if meta.get("sum_field") and reply.get(meta["sum_field"]) != len(submitted):
            raise ContractError(f"{operation_id}: reply {meta['sum_field']} does not match submitted {meta['field']}")
    if isinstance(reply, dict) and reply.get("status") == "pending":
        if len(submitted) != 1 or any(name in submitted[0] for name in ("file", "inline_file")):
            raise ContractError(f"{operation_id}: pending reply requires one mutation without a file")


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

    _default_socket = "owner_socket"

    def __init__(self, *, socket_path: Optional[str] = None, app_id: Optional[str] = None,
                 timeout: float = 30.0):
        env = os.environ
        path = socket_path or env.get(SOCKET_RULE["path_env"])
        home = env.get(SOCKET_RULE["home_env"])
        if not path:
            path = str(Path(home or (Path.home() / SOCKET_RULE["default_home"])) /
                       SOCKET_RULE[self._default_socket])
        self.socket_path = str(Path(path).expanduser())
        # Like the TypeScript SDK, distinguish inheritance from an explicit empty identity.
        selected = env.get(SOCKET_RULE["app_env"]) if app_id is None else app_id
        self.app_id = selected if selected and selected.strip() else None
        self.timeout = timeout

    def call(self, operation_id: str, request: Optional[Mapping[str, Any]] = None, *,
             path_params: Optional[Mapping[str, str]] = None,
             query: Optional[Mapping[str, Any]] = None,
             headers: Optional[Mapping[str, str]] = None) -> Any:
        _, decoded = self.call_with_status(
            operation_id, request, path_params=path_params, query=query, headers=headers,
        )
        return decoded

    def call_with_status(
        self, operation_id: str, request: Optional[Mapping[str, Any]] = None, *,
        path_params: Optional[Mapping[str, str]] = None,
        query: Optional[Mapping[str, Any]] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> tuple[int, Any]:
        """Return the declared success status and validated reply, including pending writes."""
        route = ROUTES.get(operation_id)
        if route is None:
            raise ContractError(f"unknown app operation {operation_id!r}")
        body = dict(request) if request is not None else None
        if route["request_required"] and body is None:
            raise ContractError(f"{operation_id}: request body is required")
        if body is not None and not route["request"]:
            raise ContractError(f"{operation_id}: no request body declared")
        if body is not None:
            problem = _mismatch(SCHEMAS[route["request"]], body, f"{operation_id} request", True)
            if problem:
                raise ContractError(problem)
            action = body.get("action")
            if route["action_replies"] and action is not None and action not in route["action_replies"]:
                raise ContractError(f"{operation_id}: no reply type for action {action!r}")
        path = route["path"]
        supplied_paths = set(path_params or {})
        missing_paths = set(route["path_params"]) - supplied_paths
        extra_paths = supplied_paths - set(route["path_params"])
        if missing_paths or extra_paths:
            raise ContractError(f"{operation_id}: path parameters missing={sorted(missing_paths)} extra={sorted(extra_paths)}")
        for name, parameter in route["path_params"].items():
            if path_params is None or name not in path_params:
                raise ContractError(f"{operation_id}: missing path parameter {name}")
            value = str(path_params[name])
            problem = _mismatch(parameter["schema"], value, f"{operation_id} path {name}", True)
            if problem:
                raise ContractError(problem)
            path = path.replace("{" + name + "}", quote(value, safe=""))
        if query:
            extra_query = set(query) - set(route["query_params"])
            if extra_query:
                raise ContractError(f"{operation_id}: unknown query parameters {sorted(extra_query)}")
            for name, parameter in route["query_params"].items():
                if parameter["required"] and name not in query:
                    raise ContractError(f"{operation_id}: missing query parameter {name}")
            for name, value in query.items():
                problem = _mismatch(route["query_params"][name]["schema"], value, f"{operation_id} query {name}", True)
                if problem:
                    raise ContractError(problem)
            path += "?" + urlencode(query, doseq=True)
        elif any(parameter["required"] for parameter in route["query_params"].values()):
            missing = [name for name, parameter in route["query_params"].items() if parameter["required"]]
            raise ContractError(f"{operation_id}: missing query parameters {missing}")
        sent_headers = {"Accept": "application/json"}
        if self.app_id:
            sent_headers["X-LastDB-App"] = self.app_id
        allowed_headers = {name.lower() for name in route["headers"]}
        for name, value in (headers or {}).items():
            if name.lower() not in allowed_headers:
                raise ContractError(f"{operation_id}: header {name!r} is not declared")
            parameter = route["header_params"].get(name.lower())
            if parameter:
                problem = _mismatch(parameter["schema"], value, f"{operation_id} header {name}", True)
                if problem:
                    raise ContractError(problem)
        for name, parameter in route["header_params"].items():
            if parameter["required"] and name not in {key.lower() for key in sent_headers} and name not in {key.lower() for key in (headers or {})}:
                raise ContractError(f"{operation_id}: missing header {parameter['name']}")
        sent_headers.update(headers or {})
        payload = None if body is None else json.dumps(body, allow_nan=False, separators=(",", ":")).encode()
        if payload is not None:
            sent_headers["Content-Type"] = "application/json"
        connection = _UnixConnection(self.socket_path, self.timeout)
        try:
            connection.request(route["method"], path, body=payload, headers=sent_headers)
            response = connection.getresponse()
            raw = response.read()
            status = response.status
            wait = (response.getheader("Retry-After") or "").strip()
            retry_after = int(wait) if re.fullmatch(r"[0-9]{1,19}", wait) else None
        except (OSError, http.client.HTTPException) as error:
            raise TransportError(f"{route['method']} {path}: {error}") from error
        finally:
            connection.close()
        try:
            decoded = _json_loads(raw) if raw else None
        except ValueError as error:
            raise ContractError(f"{operation_id}: HTTP {status} reply is not JSON") from error
        reply = route["replies"].get(str(status))
        if status >= 400 and reply is None:
            reply = route["replies"].get("default")
        if not reply or not (200 <= status < 300 or 400 <= status < 600):
            raise ContractError(f"{operation_id}: undeclared HTTP {status}")
        if status >= 400:
            problem = _mismatch(SCHEMAS[reply], decoded, f"{operation_id} refusal")
            if problem:
                raise ContractError(problem)
            code = decoded["error"]["code"]
            # A known code on a status the route does not declare reads under `default` when the
            # status is the code's own, on app and owner routes alike.
            if code in ERROR_HTTP_STATUS and ERROR_HTTP_STATUS[code] != status:
                raise ContractError(f"{operation_id}: HTTP {status} does not match {code}")
            raise ApiError(operation_id, status, decoded, retry_after)
        action = body.get("action") if body else None
        if isinstance(action, str):
            if route["action_replies"] and action not in route["action_replies"]:
                raise ContractError(f"{operation_id}: no reply type for action {action!r}")
            reply = route["action_replies"].get(action, reply)
        problem = _mismatch(SCHEMAS[reply], decoded, f"{operation_id} reply")
        if problem:
            raise ContractError(problem)
        _check_batch(route, body, status, decoded, operation_id)
        return status, decoded

    def update(self, *, schema: str, current: Record, set: Optional[Mapping[str, Any]] = None,
               remove: Sequence[str] = (), database: Optional[str] = None,
               headers: Optional[Mapping[str, str]] = None) -> WriteReply:
        """Edit top-level fields at the read revision. None as a field value stores JSON null."""
        request = _replacement(schema, current, {} if set is None else set, remove, database)
        return self.call("write", request, headers=headers)

    def check_version(self) -> Any:
        reply = self.call("appVersion")
        actual = reply.get("app_api_version") if isinstance(reply, dict) else None
        if actual != APP_API_VERSION:
            raise ContractError(f"node app API version {actual!r} does not match client {APP_API_VERSION}")
        return reply


class AppClient(LastDbClient):
    """Only app operations. Honor explicit and launcher paths before the app socket."""

    _default_socket = "app_socket"


def connect_app(*, socket_path: Optional[str] = None, app_id: Optional[str] = None,
                timeout: float = 30.0) -> AppClient:
    return AppClient(socket_path=socket_path, app_id=app_id, timeout=timeout)


def connect(*, socket_path: Optional[str] = None, app_id: Optional[str] = None,
            timeout: float = 30.0) -> LastDbClient:
    return LastDbClient(socket_path=socket_path, app_id=app_id, timeout=timeout)
