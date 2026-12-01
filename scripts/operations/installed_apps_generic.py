"""The generic check of one installed app, from its own manifest.

No app has code here. For each schema in `lastdb-app.json` the check uses
the app socket with the app's own id, so the node applies the app's grant:

- a schema the app may write: create one record, read it by its primary key,
  read it through EACH alternate key (`via`), delete it;
- a schema the app may only read: one read by key and one `via` read per
  alternate key. An empty page is success.

The alternate keys of a schema are the fields its manifest marks (`alternate_key`
or `sorted`, in the field-object form or in `field_keys`). LastDB computes each
entry from the record's fields, so the read through a key must be served, and
the check does not ask which records it returns. A manifest that still names a
key in `record_keys.alternates` cannot be installed on this build.

A refusal is a failure that names the app, the schema and the key. The
incident this exists for: a build refused every `via` read with `alternate key
is not declared` while every app was reported healthy (2026-11-30).
"""
import json
from pathlib import Path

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
    """Coordinates of one primary key definition: a hash, and a range when the key has one."""
    if definition.get("kind") != "hash_range":
        return {"hash": hash_value}
    return {"hash": hash_value, "range": RANGES.get(definition.get("range_type"), "r1")}


def marked_keys(entry):
    """The fields a manifest entry marks as alternate keys or as sorted: {field: hash text, None when sorted}."""
    marks = {}
    fields = entry.get("fields")
    if isinstance(fields, dict):
        marks.update({name: spec for name, spec in fields.items() if isinstance(spec, dict)})
    marks.update(entry.get("field_keys") or {})
    kinds = field_types(entry)
    found = {}
    for name, mark in marks.items():
        if mark.get("alternate_key") not in (None, False):
            value = sample(kinds.get(name))
            found[name] = MARK if value is None else str(value).lower() if isinstance(value, bool) else str(value)
        elif mark.get("sorted"):
            found[name] = None
    return found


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
            return None, f"refused (HTTP {status}): {(error or {}).get('message', page)}"
        return page, None

    def write(self, item):
        status, reply = self.call("/v1/write", {"mutations": [item]})
        if status != 200 or "error" in reply:
            return None, f"refused (HTTP {status}): {reply.get('error', {}).get('message', reply)}"
        return reply["revisions"][0], None


def via_item(schema, name, hash_value):
    """A read through a marked field; a sorted field takes no hash."""
    span = {} if hash_value is None else {"hash": hash_value}
    return {"schema": schema, "via": name, "range": span, "limit": 50, "keys_only": True}


def check_schema(socket, schema, entry, writable, scratch):
    """Every check of one schema. Returns (checks done, failures)."""
    keys = entry.get("record_keys") or {}
    primary, marked = keys.get("primary") or {"kind": "hash"}, marked_keys(entry)
    key, done, failures = address(primary, MARK), [], []

    def note(what, error):
        done.append(what)
        if error:
            failures.append({"schema": schema, "check": what, "error": error})

    revision = None
    if writable:
        record = {name: value for name, kind in field_types(entry).items()
                  if (value := sample(kind)) is not None}
        item = {"schema": schema, "op": "create", "key": key, "record": record}
        if entry.get("file_required"):
            scratch.write_text("installed apps proof\n")
            item["file"] = {"path": str(scratch), "name": "proof.txt", "media_type": "text/plain"}
        revision, error = socket.write(item)
        note("write", error)
    page, error = socket.read({"schema": schema, "key": key})
    if not error and revision is not None and len(page.get("records", [])) != 1:
        error = "the record just written was not returned by its primary key"
    note("read by primary key", error)
    for name in sorted(marked):
        page, error = socket.read(via_item(schema, name, marked[name]))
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
        done, failures = check_schema(socket, schema, entry, allowed(write, schema), scratch)
        result["schemas"] += 1
        result["alternate_keys"] += sum(1 for what in done if what.startswith("via "))
        result["checks"] += len(done)
        result["failures"].extend(failures)
    return result
