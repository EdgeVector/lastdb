"""Socket and read helpers of strict_move.py. Delete with it once no home runs a pre-strict build.

A pre-strict node cannot be read through the strict contract types, so these calls send and read plain JSON.
Standard library only.
"""
import http.client
import json
import socket
import sys
from pathlib import Path

if not Path(__file__).with_name("app_namespace.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import app_namespace  # noqa: E402

KEYS_PAGE = 1000
SCHEMAS = "/api/schemas?include_full=true&include_definitions=true&include_definition_ids=true"
_APP_API_VERSIONS = {}


class UnixConnection(http.client.HTTPConnection):  # contract-raw: reads a pre-strict node as plain JSON
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # contract-raw: reads a pre-strict node as plain JSON
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.socket_path))


def call(sock, path, body=None, headers=None):
    wire_path = path
    if path.startswith(app_namespace.CURRENT):
        app_api_version = _APP_API_VERSIONS[str(sock)]
        wire_path = app_namespace.wire_path(path, app_api_version)
    if path == "/app/read" and _APP_API_VERSIONS.get(str(sock), 0) >= app_namespace.BATCH_APP_API:
        body = {**body, "reads": [tagged_read(item) for item in body["reads"]]}
    payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
    connection = UnixConnection(sock, timeout=300)
    try:
        connection.request("GET" if body is None else "POST", wire_path, payload,
                           {"Content-Type": "application/json", "X-LastDB-Client": "one-time-strict-move", **(headers or {})})
        response = connection.getresponse()
        status, raw = response.status, response.read()
    finally:
        connection.close()
    if status != 200:
        raise RuntimeError(f"{wire_path}: HTTP {status}: {raw[:400]!r}")
    reply = json.loads(raw)
    # The old source predates generated contracts. Check the shared batch
    # invariants before callers pair records with keys or advance a copy.
    if path == "/app/read":
        results = reply.get("results")
        if not isinstance(results, list) or len(results) != len(body["reads"]):
            raise RuntimeError(f"{wire_path}: expected one result per read")
    elif path == "/app/write":
        count = len(body["mutations"])
        revisions, written = reply.get("revisions"), reply.get("written")
        if (reply.get("status") != "applied" or type(written) is not int or written != count
                or not isinstance(revisions, list) or len(revisions) != count):
            raise RuntimeError(f"{wire_path}: expected one applied revision per mutation")
    return reply


def tagged_read(item):
    """One read item in the form of a pre-freeze build (app API 6), which names the form with `kind`."""
    item = dict(item)
    if item.pop("keys_only", False):
        return {"kind": "key_list", **item}
    return {"kind": "key" if "key" in item else "range", **item}


def version_info(sock):
    version = call(sock, "/api/version")
    _APP_API_VERSIONS[str(sock)] = version["app_api_version"]
    return version


# A build at or above the pre-freeze batch (app API 6) names a database with a `database` member
# or query parameter, not with a `/api/databases/{db}/...` path, and tags each read with `kind`.
# The app API version only grows; the owner API version was renumbered.


def names_database_by_member(sock):
    """True when the build behind `sock` speaks the pre-freeze batch (the target of a move)."""
    version = _APP_API_VERSIONS.get(str(sock))
    if version is None:
        version = version_info(sock)["app_api_version"]
    return version >= app_namespace.BATCH_APP_API


# The first owner API of the unified protocol (cf3055287); every build below it is pre-strict.
STRICT_API = 57
# Since 2026-12-15 the owner API version is a contract version that was reset to 1, and the owner
# routes carry it (`/api/v<N>/`). A build that serves its versioned version route is unified.
# Owner version 2 is the pre-freeze batch; version 1 builds ran on main between the reset and
# that batch. Both are unified.
VERSIONED_OWNER_PROBES = tuple(f"/api/v{version}/version" for version in (2, 1))


def unified(sock, version):
    """True for a build of the unified protocol, false for a pre-strict build."""
    if version["api_version"] >= STRICT_API:
        return True
    for path in VERSIONED_OWNER_PROBES:
        try:
            call(sock, path)
            return True
        except RuntimeError:
            continue
    return False


def selector(db):
    """The `database` member of a read or a write item. The default database names none."""
    return {"database": db} if db else {}


def keys_read(schema, db=None, cursor=None):
    """An `/app/read` request for one page of a schema's primary keys."""
    return {"reads": [{"schema": schema, "keys_only": True, "limit": KEYS_PAGE, **selector(db),
                       **({"cursor": cursor} if cursor else {})}]}


def catalog(sock, db=None):
    if db is None:
        path = SCHEMAS
    elif names_database_by_member(sock):
        path = f"{SCHEMAS}&database={db}"
    else:
        path = f"/api/databases/{db}/schemas?" + SCHEMAS.split("?", 1)[1]
    rows = call(sock, path)["schemas"]
    return {row["name"]: row for row in rows if row.get("definition")}


def database_rows(sock):
    return call(sock, "/api/databases").get("databases", [])


def keys_of(sock, schema, db=None):
    found, cursor = [], None
    while True:
        page = call(sock, "/app/read", keys_read(schema, db, cursor))["results"][0]
        if "error" in page:
            raise RuntimeError(f"{schema}: {page['error']}")
        found.extend((k["hash"], k.get("range")) for k in page["keys"])
        cursor = page.get("next_cursor")
        if not cursor:
            return found


def wire_type(value):
    """A field type in the snake_case wire names of the target (`DateTime` -> `date_time`, `{"Array": x}`
    -> `{"array": x}`). A name already in that form is kept, so both sides of a comparison normalize alike."""
    def snake(name):
        return "".join("_" + c.lower() if c.isupper() and i else c.lower() for i, c in enumerate(name))
    if isinstance(value, str):
        return snake(value)
    if isinstance(value, dict) and len(value) == 1:
        (tag, inner), = value.items()
        tag = snake(tag)
        if tag == "object":
            return {tag: {name: wire_type(member) for name, member in inner.items()}}
        if tag == "one_of":
            return {tag: [wire_type(variant) for variant in inner]}
        return {tag: wire_type(inner)}
    return value


def wire_keys(keys):
    """record_keys with the primary range type in the wire names of the target."""
    keys = dict(keys or {})
    primary = dict(keys.get("primary") or {})
    if primary.get("range_type") is not None:
        primary["range_type"] = wire_type(primary["range_type"])
    if primary:
        keys["primary"] = primary
    return keys


# The members of an old listing definition that the declaration carries over (`DatabasesSchema` in
# contracts/lastdb_api/src/schema_def.rs takes them as one `fields` map).
STRICT_DEFINITION = {"name", "descriptive_name", "purpose_statement", "schema_type", "record_keys", "file_required",
                     "fields", "field_classifications", "field_descriptions", "field_interest_categories", "field_types",
                     "field_keys", "field_hashes", "field_versions", "field_declarations"}
# What an old listing definition also carries and a declaration does not: the node computes the identity
# and takes the owner app from the request.
COMPUTED = {"identity_hash", "identity_hash_algo_version", "owner_app_id"}
# Members the target derives: the layout from record_keys, the field hashes from each field's name,
# description, type and version. `field_declarations` has no producer and is always empty.
DERIVED = {"schema_type", "field_hashes", "field_declarations"}


def strict_definition(name, old):
    """The strict declare form of one old listing definition. The old form carried `record_keys.alternates`, always
    empty on a pre-strict home (named alternate keys are declared as field marks in `field_keys`); anything else
    with no strict form is refused, never dropped."""
    unknown = sorted(set(old) - STRICT_DEFINITION - COMPUTED - DERIVED)
    if unknown:
        raise RuntimeError(f"{name}: the definition has members with no strict form: {unknown}")
    keys = dict(old.get("record_keys") or {})
    alternates = keys.pop("alternates", None)
    if alternates:
        raise RuntimeError(f"{name}: record_keys.alternates is not empty ({sorted(alternates)}); it has no strict form")
    if set(keys) != {"primary"}:
        raise RuntimeError(f"{name}: record_keys has members with no strict form: {sorted(set(keys) - {'primary'})}")
    if old.get("field_declarations"):
        raise RuntimeError(f"{name}: field_declarations is not empty; it has no declared form")
    names = list(old.get("fields") or []) + [f for f in old.get("field_types") or {} if f not in (old.get("fields") or [])]
    fields = {}
    for field in names:
        if field not in (old.get("field_types") or {}):
            raise RuntimeError(f"{name}: field {field} has no type")
        entry = {"type": wire_type(old["field_types"][field])}
        for member, source in (("key", "field_keys"), ("description", "field_descriptions"),
                               ("classifications", "field_classifications"),
                               ("interest_category", "field_interest_categories"), ("version", "field_versions")):
            value = (old.get(source) or {}).get(field)
            if value not in (None, [], {}):
                entry[member] = value
        fields[field] = entry
    new = {k: old[k] for k in ("name", "descriptive_name", "purpose_statement") if old.get(k) is not None}
    new["record_keys"] = wire_keys(keys)
    if old.get("file_required"):
        new["file_required"] = True
    if fields:
        new["fields"] = fields
    return new
