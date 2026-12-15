# Included in the generated operational client by python_contract.py.


def _parameter(operation_id, place, name, value):
    schemas = route(operation_id)[place]
    if name not in schemas:
        raise ContractError(f"{operation_id}: unknown {place} parameter {name}")
    return validate(schemas[name], value, f"{operation_id} {place} {name}")


def _required(operation_id, place, supplied):
    missing = set(route(operation_id)["required_" + place]) - set(supplied)
    if missing:
        raise ContractError(f"{operation_id}: missing {place} parameters {sorted(missing)}")


def check_headers(operation_id, headers):
    """Check declared headers; allow Content-Type as the sole transport header."""
    entry = route(operation_id)
    seen = set()
    for name, value in (headers or {}).items():
        key = name.lower()
        if key in seen:
            raise ContractError(f"{operation_id}: duplicate header {name}")
        seen.add(key)
        if key in entry["headers"]:
            _parameter(operation_id, "headers", key, value)
        elif key != "content-type":
            raise ContractError(f"{operation_id}: header {name} is not in the contract")
    _required(operation_id, "headers", seen)


def _query(operation_id, text):
    """Decode the scalar types declared by the operation before schema validation."""
    seen = set()
    try:
        pairs = urllib.parse.parse_qsl(text, keep_blank_values=True, strict_parsing=True, errors="strict")
    except ValueError as error:
        raise ContractError(f"{operation_id}: invalid query") from error
    for name, value in pairs:
        if name in seen:
            raise ContractError(f"{operation_id}: duplicate query parameter {name}")
        seen.add(name)
        kind = route(operation_id)["query"].get(name, {}).get("type")
        if kind == "boolean" and value in ("true", "false"):
            value = value == "true"
        elif kind == "integer" and re.fullmatch(r"-?[0-9]+", value):
            try:
                value = int(value)
            except ValueError as error:
                raise ContractError(f"{operation_id}: invalid integer query parameter {name}") from error
        _parameter(operation_id, "query", name, value)
    _required(operation_id, "query", seen)


def current_path(path):
    """The current path of a route a script names without its version.

    Route paths carry their contract version (`/app/v<APP_API_VERSION>/`, `/api/v<API_VERSION>/`).
    Scripts name a route as `/app/<op>`, `/api/<route>` or `/health`; this gives the path the
    contract lists. A path that already carries a version, or names no route family, is unchanged.
    The node answers the unversioned forms only as aliases until move day
    (contracts/lastdb_api/src/route/aliases.rs).
    """
    target, mark, rest = path.partition("?")
    if target == "/health":
        target = f"/api/v{API_VERSION}/health"
    for family, version in (("/app/", APP_API_VERSION), ("/api/", API_VERSION)):
        tail = target[len(family):]
        if target.startswith(family) and not re.match(r"v[0-9]+(/|$)", tail):
            target = f"{family}v{version}/{tail}"
            break
    return target + mark + rest


def operation_for(method, path, *, check_target=True):
    """Match the route even for a deliberate refusal, validating normal request targets."""
    target, _, query = current_path(path).partition("?")
    for operation_id, entry in ROUTES.items():
        if entry["method"] != method.upper():
            continue
        pattern = re.escape(entry["path"])
        for name in entry["path_params"]:
            pattern = pattern.replace(re.escape("{" + name + "}"), f"(?P<{name}>[^/]+)")
        match = re.fullmatch(pattern, target)
        if match is None:
            continue
        if check_target:
            if "#" in path or re.search(r"%(?![0-9a-fA-F]{2})", path):
                raise ContractError(f"{operation_id}: invalid request target")
            for name, raw in match.groupdict().items():
                try:
                    value = urllib.parse.unquote(raw, errors="strict")
                except UnicodeDecodeError as error:
                    raise ContractError(f"{operation_id}: invalid UTF-8 in path parameter {name}") from error
                _parameter(operation_id, "path_params", name, value)
            _query(operation_id, query)
        return operation_id
    raise ContractError(f"no operation for {method} {target}")


def url(operation_id, path_params=None, query=None):
    """Build a checked request target from the declared parameters."""
    entry = route(operation_id)
    params = dict(path_params or {})
    if set(params) != set(entry["path_params"]):
        raise ContractError(f"{operation_id}: expected path parameters {sorted(entry['path_params'])}")
    target = entry["path"]
    for name, value in params.items():
        _parameter(operation_id, "path_params", name, value)
        target = target.replace("{" + name + "}", urllib.parse.quote(str(value), safe=""))
    pairs = []
    _required(operation_id, "query", query or {})
    for name, value in (query or {}).items():
        _parameter(operation_id, "query", name, value)
        pairs.append((name, str(value).lower() if isinstance(value, bool) else str(value)))
    return target + ("?" + urllib.parse.urlencode(pairs) if pairs else "")
