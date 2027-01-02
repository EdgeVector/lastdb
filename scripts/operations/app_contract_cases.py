"""The cases of the app contract conformance check: one per behavior of the app contract.

A case acts as the sample app on the app socket, with the grant of its manifest. `tag` names
the round, so each round writes its own keys. A case called with `kept=True` writes nothing: it
reads what the round `tag` left, which is how a later round proves the records after a restart.
The behavior ids are those of `APP_BEHAVIORS` in contracts/lastdb_api/src/behaviors.rs.
"""
import json
from pathlib import Path
import time

from harness import send_unix_request
from v1_records import contract
from record_mailbox import exercise_api as exercise_mailbox_api
from app_contract_stdio import exercise as exercise_managed_stdio
from app_contract_managed import exercise as exercise_managed_extensions

APP, OTHER = "contract-sample", "contract-other"
MAILBOX_OTHER = "contract-mailbox"
ITEM, ENTRY, LISTED, ABSENT = (f"{APP}/{name}" for name in ("Item", "Entry", "Listed", "Absent"))
THING = f"{OTHER}/Thing"
HASH = {"primary": {"kind": "hash"}}
HASH_RANGE = {"primary": {"kind": "hash_range", "range_type": "string"}}
LISTED_PER_ROUND = 25
CASES = {}


def field(name, description, kind="string", key=None):
    """One declared field: its name, type, description and optional key mark."""
    return name, kind, description, key


def schema(name, record_keys, *fields):
    """A declared schema: `fields` maps each name to its type, description and optional key mark."""
    declared_fields = {}
    for field_name, kind, description, mark in fields:
        declared_fields[field_name] = {"type": kind, "description": description, **({"key": mark} if mark else {})}
    declared = {"name": name, "record_keys": record_keys, "fields": declared_fields}
    return contract.validate("DatabasesSchema", declared)


def item_schema(*added):
    """The Item schema. `added` names fields a later version of the sample app adds."""
    return schema(ITEM, HASH,
                  field("item_id", "Stable identifier of the item."),
                  field("tag", "Label that finds the items that carry it.", key={"alternate_key": True}),
                  field("body", "Text of the item."),
                  *(field(name, "Field that a later version of the sample app added.") for name in added))


def manifests():
    """The sample app and its permission peers: the app id, grant and schemas of each manifest.

    The sample app's grant names a schema that is not installed (`Absent`), so the node's
    answer for an absent schema is reached and is not hidden by the grant check.
    """
    names = [ITEM, ENTRY, LISTED, ABSENT]
    return [
        {"app_id": APP, "access": {"read": names, "write": names, "extensions": ["mailbox"]}, "schemas": [
            item_schema(),
            schema(ENTRY, HASH_RANGE,
                   field("list", "List that holds the entry."),
                   field("position", "Place of the entry in its list."),
                   field("body", "Text of the entry.")),
            schema(LISTED, HASH, field("item_id", "Stable identifier of the listed item."))]},
        {"app_id": OTHER, "access": {"read": [THING], "write": [THING], "extensions": []}, "schemas": [
            schema(THING, HASH, field("thing_id", "Stable identifier of the thing."))]},
        {"app_id": MAILBOX_OTHER, "access": {"read": [], "write": [], "extensions": ["mailbox"]}, "schemas": []},
        *ext_manifests(),
    ]


def require(value, message):
    if not value:
        raise RuntimeError(message)


def case(behavior):
    def keep(function):
        CASES[behavior] = function
        return function
    return keep


class App:
    """One installed app on the app socket. It sends its id as X-LastDB-App, as the launcher sets it."""

    def __init__(self, node, app_id):
        self.node, self.app_id = node, app_id
        self.sock = Path(node.socket).with_name("apps.sock")

    def post(self, path, body, app_id=True, unchecked=False):
        """One call. unchecked=True sends a body that breaks the contract on purpose; the node must refuse it."""
        headers = {"Content-Type": "application/json", "X-LastDB-Client": "app-contract-conformance"}
        if app_id is not None:
            headers["X-LastDB-App"] = self.app_id if app_id is True else app_id
        status, raw, _, _, _ = send_unix_request(self.sock, "POST", path, body, headers, timeout=60,
                                                 unchecked=unchecked)
        return status, json.loads(raw)

    def read(self, *items):
        """Each read's own result. A key that the node still fills after a start is read again."""
        deadline = time.monotonic() + 60
        while True:
            status, reply = self.post("/app/read", {"reads": list(items)})
            results = reply.get("results")
            require(status == 200 and isinstance(results, list) and len(results) == len(items),
                    f"/app/read did not answer each read: {status} {reply!r}")
            filling = any((row.get("error") or {}).get("code") == "key_filling" for row in results)
            if not filling or time.monotonic() > deadline:
                return results
            time.sleep(0.2)

    def write(self, *mutations):
        status, reply = self.post("/app/write", {"mutations": list(mutations)})
        revisions = reply.get("revisions")
        require(status == 200 and reply.get("status") == "applied" and reply.get("written") == len(mutations)
                and isinstance(revisions, list) and len(revisions) == len(mutations)
                and all(isinstance(value, str) and value for value in revisions),
                f"/app/write did not report one revision for each mutation: {status} {reply!r}")
        return revisions

    def one(self, schema, key):
        records = self.read({"kind": "key", "schema": schema, "key": key})[0].get("records")
        require(isinstance(records, list) and len(records) <= 1, f"{schema} {key!r} returned {records!r}")
        return records[0] if records else None

    def via(self, value):
        page = self.read({"kind": "range", "schema": ITEM, "via": "tag", "range": {"kind": "all", "hash": value}})[0]
        require("records" in page, f"a read through the marked field failed: {page!r}")
        return sorted(row["key"]["hash"] for row in page["records"])

    def refused(self, path, body, status, code, app_id=True, unchecked=False):
        """One refusal: the status, the code and the one error shape. Returns the error.

        unchecked=True when the body breaks the contract on purpose (see App.post).
        """
        got, reply = self.post(path, body, app_id, unchecked)
        error = reply.get("error") if isinstance(reply, dict) else None
        require(got == status and isinstance(error, dict) and set(reply) == {"kind", "error"} and reply["kind"] == "error"
                and error.get("code") == code
                and isinstance(error.get("message"), str) and error["message"]
                and isinstance(error.get("retryable"), bool)
                and set(error) <= {"code", "message", "retryable", "retry_after_ms", "request_id",
                                   "index", "reason", "detail"},
                f"{path} was not refused with {status} {code} in the one error shape: {got} {reply!r}")
        return error


def create(schema, key, record):
    return {"schema": schema, "op": "create", "key": key, "record": record}


def item(name, tag, body="v1", **more):
    record = {"item_id": name, "body": body, **more}
    if tag is not None:
        record["tag"] = tag
    return create(ITEM, {"hash": name}, record)


def held(record):
    return {field: value for field, value in record.items() if value is not None}


@case("write-read")
def write_read(app, tag, kept=False):
    name, gone = f"wr-{tag}", f"wr-gone-{tag}"
    if not kept:
        first = app.write(item(name, f"wr-{tag}"))[0]
        row = app.one(ITEM, {"hash": name})
        require(row and row["revision"] == first and row["key"] == {"hash": name, "range": None}
                and held(row["record"]) == {"item_id": name, "tag": f"wr-{tag}", "body": "v1"},
                f"a read did not return the acknowledged create: {row!r}")
        sdk = python_sdk()
        client = sdk["connect_app"](socket_path=str(app.sock), app_id=app.app_id)
        try:
            client.update(schema=ITEM, current=row, set={"body": [1 << 64]})
        except sdk["ContractError"] as error:
            require("body[0]" in str(error), f"missing field path in {error}")
        else:
            raise RuntimeError("an oversized Python integer reached the node")
        changed = client.update(schema=ITEM, current=row, set={"body": "v2"})
        require(changed["status"] == "applied" and changed["revisions"][0] != first,
                "a replace kept the revision")
        revision = app.write(item(gone, None))[0]
        app.write({"schema": ITEM, "op": "delete", "key": {"hash": gone}, "revision": revision})
    row = app.one(ITEM, {"hash": name})
    require(row and held(row["record"]) == {"item_id": name, "tag": f"wr-{tag}", "body": "v2"},
            f"a read did not return the acknowledged replace: {row!r}")
    require(app.one(ITEM, {"hash": gone}) is None, "a read returned a record after its acknowledged delete")


@case("range")
def range_order(app, tag, kept=False):
    here, there = f"list-{tag}", f"list-other-{tag}"
    if not kept:
        app.write(*[create(ENTRY, {"hash": here, "range": position},
                           {"list": here, "position": position, "body": position.upper()})
                    for position in "caebd"],
                  create(ENTRY, {"hash": there, "range": "b"}, {"list": there, "position": "b", "body": "B"}))
    pages = app.read({"kind": "range", "schema": ENTRY, "range": {"kind": "all", "hash": here}},
                     {"kind": "range", "schema": ENTRY, "range": {"kind": "bounds", "hash": here, "start": "b", "end": "d"}},
                     {"kind": "range", "schema": ENTRY, "range": {"kind": "prefix", "hash": here, "prefix": "c"}},
                     {"kind": "range", "schema": ENTRY, "range": {"kind": "all", "hash": here}, "keys_only": True},
                     {"kind": "key", "schema": ENTRY, "key": {"hash": here, "range": "e"}})
    got = [[row["key"]["range"] for row in page["records"]] for page in pages[:3] + pages[4:]]
    require(got == [list("abcde"), ["b", "c"], ["c"], ["e"]], f"the range reads differ: {got!r}")
    require(all(row["key"]["hash"] == here and held(row["record"])["body"] == row["key"]["range"].upper()
                for row in pages[0]["records"]), "a range read returned another hash or another record")
    require([key["range"] for key in pages[3]["keys"]] == list("abcde") and "records" not in pages[3],
            f"the keys under one hash differ: {pages[3]!r}")
    found, cursor = [], None
    for _ in range(5):
        read = {"kind": "range", "schema": ENTRY, "range": {"kind": "all", "hash": here}, "limit": 2}
        page = app.read({**read, "cursor": cursor} if cursor else read)[0]
        require(len(page["records"]) <= 2, "a page held more records than its limit")
        found += [row["key"]["range"] for row in page["records"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    require(found == list("abcde") and cursor is None, f"the pages of one hash differ: {found!r}")


@case("alternate-key")
def alternate_key(app, tag, kept=False):
    names = [f"ak-{tag}-{number}" for number in range(1, 5)]
    red, blue = f"red-{tag}", f"blue-{tag}"
    if not kept:
        revisions = app.write(item(names[0], red), item(names[1], red), item(names[2], blue), item(names[3], None))
        require(app.via(red) == names[:2] and app.via(blue) == [names[2]],
                f"a read through the marked field differs: {app.via(red)!r} {app.via(blue)!r}")
        app.write({**item(names[1], blue), "op": "replace", "revision": revisions[1]},
                  {"schema": ITEM, "op": "delete", "key": {"hash": names[0]}, "revision": revisions[0]})
    require(app.via(red) == [] and app.via(blue) == names[1:3] and app.via(f"none-{tag}") == [],
            f"a read through the marked field does not follow the records: {app.via(red)!r} {app.via(blue)!r}")
    page = app.read({"kind": "range", "schema": ITEM, "via": "tag", "range": {"kind": "all", "hash": blue}})[0]
    require(all(held(row["record"])["tag"] == blue for row in page["records"]),
            "a read through the marked field returned a record with another value")


@case("batch")
def batch(app, tag, kept=False):
    names = [f"batch-{tag}-{number}" for number in range(3)]
    if not kept:
        revisions = app.write(*[item(name, None, name) for name in names])
        require(len(set(revisions)) == 3, "three creates in one list did not each get a revision")
        extra = f"batch-{tag}-extra"
        error = app.refused("/app/write", {"mutations": [item(extra, None), item(names[0], None, "again")]},
                            409, "conflict")
        require(error.get("index") == 1 and error.get("reason") == "exists",
                f"a refused list did not name its mutation and why: {error!r}")
        require(app.one(ITEM, {"hash": extra}) is None, "a refused list wrote one of its records")
    reads = [{"kind": "key", "schema": ITEM, "key": {"hash": name}} for name in names]
    results = app.read(*reads, {"kind": "key", "schema": ITEM, "key": {"hash": f"batch-{tag}-missing"}})
    require([held(page["records"][0]["record"])["body"] for page in results[:3]] == names
            and results[3]["records"] == [],
            f"a list of reads did not answer each read in order: {results!r}")
    for invalid, code in [({"schema": ITEM}, "invalid_request"),
                          ({"kind": "unknown", "schema": ITEM}, "invalid_request"),
                          ({**reads[0], "nope": 1}, "unknown_fields")]:
        error = app.refused("/app/read", {"reads": [reads[0], invalid]}, 400, code, unchecked=True)
        require(error.get("index") == 1, f"a malformed read did not name its position: {error!r}")
    error = app.refused("/app/write", {"mutations": [item(f"batch-{tag}-unused", None),
                        {"schema": ITEM, "op": "create", "key": {"hash": "x"}}]},
                        400, "invalid_request", unchecked=True)
    require(error.get("index") == 1, f"a malformed write did not name its position: {error!r}")


@case("keys-listing")
def keys_listing(app, tag, kept=False):
    def names(of):
        return [f"listed-{of}-{number:02d}" for number in range(LISTED_PER_ROUND)]
    if not kept:
        revisions = app.write(*[create(LISTED, {"hash": name}, {"item_id": name}) for name in names(tag)])
        app.write({"schema": LISTED, "op": "delete", "key": {"hash": names(tag)[0]}, "revision": revisions[0]})
    expected = sorted(name for of in app.rounds for name in names(of)[1:])
    found, cursor = [], None
    for _ in range(len(expected) // 10 + 2):
        read = {"kind": "key_list", "schema": LISTED, "limit": 10}
        page = app.read({**read, "cursor": cursor} if cursor else read)[0]
        require("keys" in page and "records" not in page and len(page["keys"]) <= 10, f"a key page differs: {page!r}")
        found += [key["hash"] for key in page["keys"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    require(cursor is None and len(found) == len(set(found)) and sorted(found) == expected,
            f"the key listing did not return every key once: {len(found)} keys, {len(expected)} expected")


@case("grant")
def grant(app, tag, kept=False):
    if kept:
        return
    other, name = App(app.node, OTHER), f"thing-{tag}"
    other.write(create(THING, {"hash": name}, {"thing_id": name}))
    page = app.read({"kind": "key", "schema": THING, "key": {"hash": name}}, {"kind": "key", "schema": ITEM, "key": {"hash": name}})
    require(page[0].get("error", {}).get("code") == "permission_denied" and page[1].get("records") == [],
            f"a read outside the grant was not refused beside a read inside it: {page!r}")
    stray = f"thing-stray-{tag}"
    app.refused("/app/write", {"mutations": [create(THING, {"hash": stray}, {"thing_id": stray})]},
                403, "permission_denied")
    require(other.one(THING, {"hash": stray}) is None, "a write outside the grant wrote a record")
    require(other.one(THING, {"hash": name}) is not None, "the granted app did not read its own record")
    app.refused("/app/x/changes", {"limit": 0}, 403, "permission_denied")
    reads = {"reads": [{"kind": "key", "schema": ITEM, "key": {"hash": name}}]}
    app.refused("/app/read", reads, 403, "permission_denied", app_id=None)
    app.refused("/app/read", reads, 403, "permission_denied", app_id="contract-unregistered")


@case("declare")
def declare(app, tag, kept=False):
    name, later, added = f"decl-{tag}", f"decl-later-{tag}", f"note_{tag}"
    if not kept:
        app.write(item(name, f"decl-{tag}"))
        app.declare_schema(APP, item_schema(added))
        app.write(item(later, f"decl-{tag}", **{added: "added"}))
        # The first version of the sample app is declared again, as a reinstall sends it.
        reply = app.declare_schema(APP, item_schema())
        require(reply.get("resolution") == "reuse", f"declaring an installed schema again changed it: {reply!r}")
    require(app.via(f"decl-{tag}") == sorted([name, later]),
            "records are not read through the marked field after their schema was declared again")
    row = app.one(ITEM, {"hash": later})
    require(row and held(row["record"]) == {"item_id": later, "tag": f"decl-{tag}", "body": "v1", added: "added"},
            f"a record lost a field after its schema was declared again: {row!r}")
    row = app.one(ITEM, {"hash": name})
    require(row and held(row["record"]) == {"item_id": name, "tag": f"decl-{tag}", "body": "v1"},
            f"a record written before the schema was declared again is not read: {row!r}")


@case("mailbox")
def mailbox(app, tag, kept=False):
    objects = getattr(app, "mailbox_objects", {})
    previous = objects[tag] if kept else None

    def call(app_id, body, unchecked=False):
        return app.post("/app/x/mailbox", body, app_id, unchecked)

    current = exercise_mailbox_api(call, (APP, MAILBOX_OTHER, OTHER), previous)
    if not kept:
        objects[tag] = current
        app.mailbox_objects = objects


@case("managed-step-stdio")
def managed_step_stdio(app, tag, kept=False):
    exercise_managed_stdio(app)


@case("managed-extensions")
def managed_extensions(app, tag, kept=False):
    exercise_managed_extensions(app)


@case("errors")
def errors(app, tag, kept=False):
    if kept:
        return
    name = f"err-{tag}"
    revision = app.write(item(name, None))[0]
    stale = "0" * len(revision)
    for body, reason in [(item(name, None), "exists"),
                         ({**item(f"err-absent-{tag}", None), "op": "replace", "revision": revision}, "absent"),
                         ({**item(name, None, "v2"), "op": "replace", "revision": stale}, "revision"),
                         ({"schema": ITEM, "op": "delete", "key": {"hash": name}, "revision": stale}, "revision")]:
        error = app.refused("/app/write", {"mutations": [body]}, 409, "conflict")
        require(error.get("index") == 0 and error.get("reason") == reason,
                f"a write whose condition does not hold did not name why ({reason}): {error!r}")
    row = app.one(ITEM, {"hash": name})
    require(row and row["revision"] == revision, "a refused write changed the record")
    for path, body in [("/app/read", {"reads": []}), ("/app/write", {"mutations": []}),
                       ("/app/write", {"mutations": [{"schema": ITEM, "op": "create", "key": {"hash": "x"}}]})]:
        # Each body breaks the contract on purpose.
        app.refused(path, body, 400, "invalid_request", unchecked=True)
    # A name the contract does not have, a field or an operation, is unknown_fields on both sockets.
    for path, body in [("/app/write", {"mutations": [{**item(f"err-op-{tag}", None), "op": "put"}]}),
                       ("/app/read", {"reads": [{"kind": "key", "schema": ITEM, "key": {"hash": "x"}, "nope": 1}]})]:
        app.refused(path, body, 400, "unknown_fields", unchecked=True)
    # A well formed write that names a field the schema does not have.
    app.refused("/app/write", {"mutations": [create(ITEM, {"hash": f"err-field-{tag}"}, {"nope": "x"})]},
                400, "unknown_fields")
    app.refused("/app/write", {"mutations": [create(ABSENT, {"hash": "x"}, {})]}, 404, "schema_absent")
    oversized = b'{"reads":[]}' + b" " * (8 * 1024 * 1024)
    app.refused("/app/read", oversized, 413, "too_large", unchecked=True)
    pages = app.read({"kind": "key", "schema": ABSENT, "key": {"hash": "x"}}, {"kind": "range", "schema": ITEM, "via": "body", "range": {"kind": "all", "hash": "x"}},
                     {"kind": "key", "schema": ITEM, "key": {"hash": name}})
    codes = [(page.get("error") or {}).get("code") for page in pages]
    require(codes == ["schema_absent", "invalid_request", None]
            and all(set(page["error"]) == {"code", "message", "retryable"} and page["error"]["message"]
                    and page["error"]["retryable"] is False for page in pages[:2]),
            f"a refused read did not carry its own error in the one shape: {pages!r}")


from app_contract_cases_ext import cleanup_launcher_dirs, ext_manifests, python_sdk  # noqa: E402, F401
import app_contract_cases_progress  # noqa: E402, F401
