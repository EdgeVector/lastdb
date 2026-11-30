"""The generic check of one installed app, from its own manifest.

No app has code here. For each schema in `lastdb-app.json` the check uses
the app socket with the app's own id, so the node applies the app's grant:

- a schema the app may write: create one record, read it by its primary key,
  read it through EACH alternate key (`via`), delete it;
- a schema the app may only read: one read by key and one `via` read per
  alternate key. An empty page is success.

The alternate keys of a schema are the names its manifest declares and the
names declared on this device with the `alternate-keys` extension, which an
app declares in its own setup or commands. So the app's commands run first.
A device key is computed from the record's fields, so the read through it
uses the hash its definition gives for the record this check wrote.

A refusal is a failure that names the app, the schema and the key. The
incident this exists for: a build refused every `via` read with `alternate key
is not declared` while every app was reported healthy (2026-11-30).
"""
import json
from pathlib import Path
from urllib.parse import quote

from harness import send_unix_request

MARK = "lastdb-app-gate"
SAMPLES = {"String": MARK, "DateTime": "2026-01-01T00:00:00Z", "Date": "2026-01-01",
           "Boolean": False, "Integer": 0}
RANGES = {"String": "r1", "Integer": "0", "Boolean": "false", "Date": "1970-01-01",
          "DateTime": "1970-01-01T00:00:00Z"}


def full_name(app_id, name):
    """A bare manifest name is declared under the app id."""
    return name if "/" in name else f"{app_id}/{name}"


def field_types(entry):
    fields = entry.get("fields")
    if isinstance(fields, dict):
        return {name: spec.get("type") for name, spec in fields.items()}
    return dict(entry.get("field_types") or {})


def sample(kind):
    """A value the node accepts for one field type, or None to leave the field out."""
    if isinstance(kind, str):
        return SAMPLES.get(kind)
    if isinstance(kind, dict) and kind.get("Array") in SAMPLES:
        return [SAMPLES[kind["Array"]]]
    return None


def address(definition, hash_value):
    """Coordinates of one key definition: a hash, and a range when the key has one."""
    if definition.get("kind") != "hash_range":
        return {"hash": hash_value}
    return {"hash": hash_value, "range": RANGES.get(definition.get("range_type"), "r1")}


def allowed(side, name):
    """True when one side of the signed access names the schema, or names all."""
    return side == "*" or (isinstance(side, (dict, list)) and name in side)


class AppSocket:
    """POST on apps.sock as one registered app."""

    def __init__(self, owner_socket, app_id):
        self.socket, self.app_id = Path(owner_socket).with_name("apps.sock"), app_id

    def call(self, path, body):
        headers = {"Content-Type": "application/json", "X-LastDB-App": self.app_id,
                   "X-LastDB-Client": "installed-apps-proof"}
        status, raw, _, _, _ = send_unix_request(self.socket, "POST", path, body, headers, timeout=30)
        try:
            return status, json.loads(raw)
        except ValueError:
            return status, {"error": {"code": "unreadable", "message": raw[:300].decode("utf-8", "replace")}}

    def read(self, item):
        """One read item: (page, None) or (None, refusal text)."""
        status, reply = self.call("/v1/read", {"reads": [item]})
        results = reply.get("results") if isinstance(reply, dict) else None
        page = results[0] if isinstance(results, list) and len(results) == 1 else reply
        error = page.get("error") if isinstance(page, dict) else {"message": repr(page)}
        if status != 200 or error:
            return None, f"HTTP {status}: {(error or {}).get('message', page)}"
        return page, None

    def write(self, item):
        status, reply = self.call("/v1/write", {"mutations": [item]})
        if status != 200 or "error" in reply:
            return None, f"HTTP {status}: {reply.get('error', {}).get('message', reply)}"
        return reply["revisions"][0], None


def device_keys(owner_socket, schema):
    """The keys this device declares for one schema: {name: definition}. None on a build without them."""
    headers = {"X-LastDB-Client": "installed-apps-proof"}
    status, raw, _, _, _ = send_unix_request(
        owner_socket, "GET", "/v1/x/alternate-keys?schema=" + quote(schema, safe=""), None, headers, timeout=30)
    try:
        reply = json.loads(raw)
    except ValueError:
        return {}
    if status != 200 or not isinstance(reply.get("keys"), list):
        return {}
    return {key["name"]: key.get("definition") or {} for key in reply["keys"]}


def via_hash(name, definition, record):
    """The hash to read through one key, and whether the written record must be under it."""
    if definition is None:
        # A schema address: the write supplied it.
        return f"{MARK}-{name}", True
    source = definition.get("hash") or {}
    value = source.get("literal") if "literal" in source else record.get(source.get("field"))
    parts = [record.get(part.get("field")) for part in definition.get("range") or []]
    if isinstance(value, str) and all(isinstance(part, str) for part in parts):
        return value, True
    return f"{MARK}-{name}", False


def via_item(schema, name, hash_value):
    return {"schema": schema, "via": name, "range": {"hash": hash_value}, "limit": 50, "keys_only": True}


def check_schema(socket, schema, entry, writable, scratch, device):
    """Every check of one schema. Returns (checks done, failures)."""
    keys = entry.get("record_keys") or {}
    primary, alternates = keys.get("primary") or {"kind": "hash"}, keys.get("alternates") or {}
    key, done, failures, record = address(primary, MARK), [], [], {}

    def note(what, error):
        done.append(what)
        if error:
            failures.append({"schema": schema, "check": what, "error": error})

    revision, addresses = None, {name: address(spec, f"{MARK}-{name}") for name, spec in alternates.items()}
    if writable:
        record = {name: value for name, kind in field_types(entry).items()
                  if (value := sample(kind)) is not None}
        item = {"schema": schema, "op": "create", "key": key, "record": record}
        if addresses:
            item["alternates"] = addresses
        if entry.get("file_required"):
            scratch.write_text("installed apps proof\n")
            item["file"] = {"path": str(scratch), "name": "proof.txt", "media_type": "text/plain"}
        revision, error = socket.write(item)
        note("write", error)
    page, error = socket.read({"schema": schema, "key": key})
    if not error and revision is not None and len(page.get("records", [])) != 1:
        error = "the record just written was not returned by its primary key"
    note("read by primary key", error)
    for name in sorted(set(alternates) | set(device)):
        hash_value, held = via_hash(name, device.get(name), record)
        page, error = socket.read(via_item(schema, name, hash_value))
        if (not error and held and revision is not None
                and key["hash"] not in [row.get("hash") for row in page.get("keys", [])]):
            error = "the record just written was not returned through this key"
        note(f"via {name}", error)
    if revision is not None:
        _, error = socket.write({"schema": schema, "op": "delete", "key": key, "revision": revision})
        note("delete", error)
    return done, failures


def check_app(owner_socket, app_id, manifest, access, scratch):
    """The generic check of one installed app. `access` is the signed access of its listing."""
    socket = AppSocket(owner_socket, app_id)
    read, write = (access or {}).get("read", []), (access or {}).get("write", [])
    result = {"schemas": 0, "alternate_keys": 0, "checks": 0, "failures": [], "skipped": []}
    for entry in manifest.get("schemas") or []:
        schema = full_name(app_id, entry["name"])
        if not allowed(read, schema):
            result["skipped"].append(schema)
            continue
        done, failures = check_schema(socket, schema, entry, allowed(write, schema), scratch,
                                      device_keys(owner_socket, schema))
        result["schemas"] += 1
        result["alternate_keys"] += sum(1 for what in done if what.startswith("via "))
        result["checks"] += len(done)
        result["failures"].extend(failures)
    return result
