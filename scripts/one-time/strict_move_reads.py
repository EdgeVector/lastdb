"""Socket and read helpers of strict_move.py. Delete with it once no home runs a pre-strict build.

A pre-strict node cannot be read through the strict contract types, so these calls send and read plain JSON.
Standard library only.
"""
import http.client
import json
import socket

KEYS_PAGE = 1000
SCHEMAS = "/api/schemas?include_full=true&include_definitions=true&include_definition_ids=true"


class UnixConnection(http.client.HTTPConnection):  # contract-raw: reads a pre-strict node as plain JSON
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # contract-raw: reads a pre-strict node as plain JSON
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.socket_path))


def call(sock, path, body=None, headers=None):
    payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
    connection = UnixConnection(sock, timeout=300)
    try:
        connection.request("GET" if body is None else "POST", path, payload,
                           {"Content-Type": "application/json", "X-LastDB-Client": "one-time-strict-move", **(headers or {})})
        response = connection.getresponse()
        status, raw = response.status, response.read()
    finally:
        connection.close()
    if status != 200:
        raise RuntimeError(f"{path}: HTTP {status}: {raw[:400]!r}")
    return json.loads(raw)


def selector(db):
    """The `database` member of a read or a write item. The default database names none."""
    return {"database": db} if db else {}


# `keys_read` is one request body scripts/lints/home_copy_contract.py checks. copy.py re-exports it.
def keys_read(schema, db=None, cursor=None):
    """A `/v1/read` request for one page of a schema's primary keys."""
    return {"reads": [{"schema": schema, "keys_only": True, "limit": KEYS_PAGE, **selector(db),
                       **({"cursor": cursor} if cursor else {})}]}


def catalog(sock, db=None):
    path = SCHEMAS if db is None else f"/api/databases/{db}/schemas?" + SCHEMAS.split("?", 1)[1]
    rows = call(sock, path)["schemas"]
    return {row["name"]: row for row in rows if row.get("definition")}


def database_rows(sock):
    return call(sock, "/api/databases").get("databases", [])


def keys_of(sock, schema, db=None):
    found, cursor = [], None
    while True:
        page = call(sock, "/v1/read", keys_read(schema, db, cursor))["results"][0]
        if "error" in page:
            raise RuntimeError(f"{schema}: {page['error']}")
        found.extend((k["hash"], k.get("range")) for k in page["keys"])
        cursor = page.get("next_cursor")
        if not cursor:
            return found
