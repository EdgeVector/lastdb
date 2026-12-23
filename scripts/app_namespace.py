"""Select historical routes for an explicit migration or upgrade client only."""
import json
from pathlib import Path
import re

_RULE = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
CURRENT = _RULE["current"]
FIRST_CURRENT = _RULE["first_current"]


def alias_form(path):
    """The unversioned form of a route path, which every build released so far serves.

    Route paths carry their contract version since 2026-12-15 (`/app/v6/read`, `/api/v2/status`).
    An earlier build serves only the unversioned form; a later build serves it as an alias until
    move day (contracts/lastdb_api/src/route/aliases.rs). A cross-build client sends this form.
    """
    if re.match(r"/api/v[0-9]+/health(\?|$)", path):
        return "/health" + path.partition("/health")[2]
    return re.sub(r"^/(app|api)/v[0-9]+/", r"/\1/", path)


def wire_path(path, version):
    path = alias_form(path)
    if not path.startswith(CURRENT):
        return path
    if type(version) is not int or version < 1:
        raise ValueError("read a valid daemon app version before using app routes")
    if version < FIRST_CURRENT:
        return _RULE["legacy"] + path[len(CURRENT):]
    return path


# The app API version of the pre-freeze batch (app 6, owner 2). A client of a released build
# chooses the request form from the app API version that build reports, never from a refusal.
BATCH_APP_API = 6


# Owner routes the glossary rename (#2588) changed. That rename kept app API 6 / owner API 2, so
# the app API version cannot select the name: try the current path first, then this form on a 404.
PREVIOUS_OWNER_PATHS = {"system/boot": "system/boot-identity", "system/identity": "system/auto-identity",
                        "db/storage": "db/native-status", "db/alternate-keys": "db/alternate-index"}


def previous_owner_path(path):
    """Unversioned owner path a build from before the glossary rename (#2588) serves for `path`."""
    path = alias_form(path)
    if not path.startswith("/api/"):
        return path
    rest = path[len("/api/"):]
    return "/api/" + PREVIOUS_OWNER_PATHS.get(rest, rest)


def schema_form(version, build):
    """Only two signed nightlies share app API 6 with a different schema dialect.
    Earlier releases use a list. Unknown builds must satisfy the current contract."""
    if version < BATCH_APP_API or build in _RULE["list_builds"]:
        return "list"
    if build in _RULE["pascal_map_builds"]:
        return "pascal_map"
    return "current"


def previous_form(path, body, version, build=None):
    """`body` as a build of app API `version` takes it.

    Before the batch, read items carry no `kind` and a key list is `keys_only`.
    Before #2590, a write names `database` on each mutation instead of once on the request
    (app API was not raised for that change, so a previous build is selected by this rewrite
    when the caller already chose a previous-build exchange).
    """
    if body is None:
        return body
    aliased = alias_form(path)
    # #2590: WriteRequest carries one optional database. Builds from before that expect
    # database on each mutation; a top-level database is an unknown field.
    if (aliased == f"{CURRENT}write" and body.get("database") is not None
            and version is not None and schema_form(version, build) == "list"):
        database = body["database"]
        return {"mutations": [{**item, "database": database} for item in body["mutations"]]}
    if version is None or version >= BATCH_APP_API or aliased != f"{CURRENT}read":
        return body
    reads = []
    for item in body["reads"]:
        old = {name: value for name, value in item.items() if name != "kind"}
        if item.get("kind") == "key_list":
            old["keys_only"] = True
        reads.append(old)
    return {**body, "reads": reads}


def refuses_read_kind(socket, version, send):
    """Whether the build behind `socket` refuses a read item's `kind`. A build below app API 6 does.
    A benchmark baseline is a main build at the candidate's app API version, so the version cannot
    tell; one read of an absent schema in the tagged form asks that build before anything is
    measured. Once main holds the tagged form, no baseline refuses it and this probe can go."""
    if version < BATCH_APP_API:
        return True
    probe = {"reads": [{"kind": "key", "schema": "benchmark-probe/Absent", "key": {"hash": "probe"}}]}
    status, raw, _, _, _ = send(socket, "POST", wire_path(f"{CURRENT}read", version), probe,
                                {"Content-Type": "application/json", "X-LastDB-Client": "github-benchmark"},
                                timeout=60, contract_check=False)
    return status == 400 and b"unknown field `kind`" in raw
