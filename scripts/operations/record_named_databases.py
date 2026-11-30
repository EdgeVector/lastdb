"""Owned named databases on a fresh generated home.

Creates sibling databases under ordinary names, including names
that used to be reserved, and checks that the same key stays isolated. After
the daemon restarts, the same database ids still return those values through
the socket and the lastdb CLI.

RecordById on each named database is still placed by
POST /api/databases/{id}/schemas/seed-system, which requires an isolated copy.
demo/CircleNote is placed by POST /api/databases/{id}/apps/declare-schema,
written and read with the database field, and absent from the personal database.
"""
import json
import os
from pathlib import Path
import subprocess
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from harness import mutation  # noqa: E402
import v1_records as v1  # noqa: E402
from record_runs import (  # noqa: E402
    FIELDS, MISSING_DATABASE, RANGED, definition, refused, require,
    require_hex32_id, system_seed,
)


def prepare(node, cli, output):
    require(read_value(node, None) == "v3", "personal key one changed before named databases")
    refuse(node, {"name": "personal"}, "invalid database name")
    # A database has no kind: a create that names one is refused, whatever it names.
    refuse(node, {"name": "notes", "kind": "personal"}, "unknown field kind")
    refuse(node, {"name": "notes", "kind": "shareable"}, "unknown field kind")
    refuse(node, {"name": "notes", "spec": {"name": "notes", "version": 1}}, "invalid database sharing mode")
    refuse(node, {"name": "social", "spec": {"name": "social", "version": 1}},
           "invalid database sharing mode")
    notes = create(node, "notes")
    refused(lambda: node.call("/api/databases/spec", {
        "id": notes["id"], "spec": {"name": "notes", "version": 1},
    }), "filtered share specs are not supported")
    refuse(node, {"name": "draft", "spec": {"name": "notes", "version": 0}},
           "invalid database sharing mode")
    family = create(node, "family", sharing_mode="whole_database")
    alpha = create(node, "alpha")
    work = create(node, "work", sharing_mode="whole_database")
    graph = create(node, "graph", sharing_mode="whole_database")
    refuse(node, {"name": "family", "sharingMode": "whole_database"}, "already registered")
    personal_id = owner_id(node)
    refused(lambda: node.call("/api/databases/spec", {
        "id": personal_id, "spec": {"name": "family", "version": 1},
    }), "filtered share specs are not supported")
    refused(lambda: node.call("/api/databases/spec", {
        "id": alpha["id"], "spec": {"name": "notes", "version": 1},
    }), "filtered share specs are not supported")
    install(node, notes["id"])
    install(node, family["id"])
    install(node, alpha["id"])
    install(node, work["id"])
    install(node, graph["id"])
    place_named_schema(node, family["id"])
    write_value(node, notes["id"], "owner-only")
    write_value(node, family["id"], "family")
    write_value(node, alpha["id"], "alpha")
    write_value(node, work["id"], "work")
    write_value(node, graph["id"], "graph")
    require(read_value(node, None) == "v3", "a sibling write changed personal")
    require(read_value(node, "notes") == "owner-only", "notes did not keep its value")
    require(read_value(node, family["id"]) == "family", "family did not keep its value")
    require(read_value(node, "family") == "family", "the owned name did not select its store")
    require(read_value(node, alpha["id"]) == "alpha", "alpha did not keep its value")
    require(read_value(node, work["id"]) == "work", "work did not keep its value")
    require(read_value(node, graph["id"]) == "graph", "graph did not keep its value")
    refused(lambda: read_value(node, MISSING_DATABASE), "database is not registered on this node")
    saved = {
        "personal_id": personal_id,
        "notes_id": notes["id"],
        "family_id": family["id"],
        "alpha_id": alpha["id"],
        "work_id": work["id"],
        "graph_id": graph["id"],
    }
    (output / "named-databases.json").write_text(json.dumps(saved))
    check_list(node, saved)
    cli_read(node, cli, family["id"], "family")
    cli_read(node, cli, "alpha", "alpha")
    print("Named databases: create under ordinary names and keyed isolation passed", flush=True)


def check(node, cli, output):
    saved = json.loads((output / "named-databases.json").read_text())
    require(read_value(node, None) == "v3", "personal changed across restart")
    require(read_value(node, saved["notes_id"]) == "owner-only", "notes changed across restart")
    require(read_value(node, saved["family_id"]) == "family", "family changed across restart")
    require(read_value(node, saved["alpha_id"]) == "alpha", "alpha changed across restart")
    require(read_value(node, saved["work_id"]) == "work", "work changed across restart")
    require(read_value(node, saved["graph_id"]) == "graph", "graph changed across restart")
    require(owner_id(node) == saved["personal_id"], "the personal database id changed across restart")
    check_placed_schema(node, saved["family_id"])
    check_list(node, saved)
    cli_read(node, cli, saved["family_id"], "family")
    cli_read(node, cli, "family", "family")
    cli_read(node, cli, "personal", "v3")
    cli_read(node, cli, "notes", "owner-only")
    wrong = run_cli(node, cli, MISSING_DATABASE)
    require(wrong.returncode == 1 and "database is not registered" in wrong.stderr,
            "an unknown database selector read personal data: " + wrong.stderr)
    check_cli_operations(node, cli, output, saved["notes_id"])
    print("Named databases survived restart with the same ids and isolated values", flush=True)


def create(node, name, sharing_mode=None):
    body = {"name": name}
    if sharing_mode is not None:
        body["sharingMode"] = sharing_mode
    database = node.call("/api/databases", body)[0]["database"]
    require(database["name"] == name and database["default"] is False, "create returned the wrong row")
    require(no_kind(database) and database["may"]["write"] is True and database["state"] == "ready",
            "create was not ready: " + repr(database))
    if sharing_mode == "whole_database":
        require(database.get("sharingMode") == "whole_database",
                "create did not store whole-database sharing")
        require(database["spec"] == {"name": "whole-database", "version": 1},
                "create did not store the whole-database binding")
    else:
        require(database["spec"] is None, "create stored an unexpected spec binding")
    require_hex32_id(database["id"])
    return database


def install(node, database_id):
    schema = definition("RecordById", "Hash", FIELDS, {"by_bucket": RANGED},
                        description_prefix="Named database example ")
    system_seed(node, schema, database_id)


PLACED_SCHEMA = "demo/CircleNote"
PLACED_NOTE = "placed in the named database"


def place_named_schema(node, database_id):
    """Place one app schema in an owned database and write one record of it there."""
    schema = definition(PLACED_SCHEMA, "Hash", ["id", "note"], description_prefix="Named database ")
    schema.pop("source", None)
    placed = node.call(f"/api/databases/{database_id}/apps/declare-schema", {
        "app_id": "demo", "schema": schema,
    })[0]
    require(placed.get("schema_name") == PLACED_SCHEMA and placed.get("namespace") == "demo"
            and placed.get("resolution") == "register" and placed.get("schema") == PLACED_SCHEMA,
            "declare-schema did not place the schema in the named database: " + repr(placed))
    v1.write_items(node, [v1.create_item(
        PLACED_SCHEMA, {"hash": "one"}, {"id": "one", "note": PLACED_NOTE}, database=database_id,
    )])
    check_placed_schema(node, database_id)


def check_placed_schema(node, database_id):
    rows = v1.read_items(node, [v1.point(PLACED_SCHEMA, {"hash": "one"}, database=database_id)])[0]["records"]
    require(len(rows) == 1 and rows[0]["record"]["note"] == PLACED_NOTE,
            "the named database did not return the placed schema record")
    require(PLACED_SCHEMA in schema_names(node, database_id),
            "the named database does not list the placed schema")
    require(PLACED_SCHEMA not in schema_names(node, None),
            "the placed schema is also on the personal database")


def schema_names(node, database_id):
    path = "/api/schemas" if database_id is None else f"/api/databases/{database_id}/schemas"
    return {row["name"] for row in node.call(path)[0]["schemas"]}


def write_value(node, database_id, value):
    v1.write_items(node, [v1.create_item(
        "RecordById", {"hash": "one"}, {"id": "one", "bucket": "b1", "value": value},
        alternates={"by_bucket": {"hash": "b1", "range": "one"}}, database=database_id,
    )])


def read_value(node, database):
    options = {} if database is None else {"database": database}
    rows = v1.read_items(node, [v1.point("RecordById", {"hash": "one"}, **options)])[0]["records"]
    require(len(rows) == 1, f"{database or 'personal'} returned {len(rows)} rows for key one")
    return rows[0]["record"]["value"]


def owner_id(node):
    rows = node.call("/api/databases")[0]["databases"]
    owner = rows[0]
    require(owner["name"] == "personal" and owner["default"] is True and owner["spec"] is None,
            "the first row is no longer the default database")
    return owner["id"]


def no_kind(row):
    """A row says what this node may do in the database. It names no kind of database."""
    return not {"kind", "access", "selfAccess"} & set(row)


def check_list(node, saved):
    rows = node.call("/api/databases")[0]["databases"]
    by_name = {row["name"]: row for row in rows}
    require(by_name["personal"]["id"] == saved["personal_id"], "personal id changed")
    notes = by_name["notes"]
    require(notes["id"] == saved["notes_id"] and notes["spec"] is None, "notes lost its registration")
    require(all(no_kind(row) for row in rows) and [row["default"] for row in rows] == [True] + [False] * 5,
            "a row names a kind, or the default flag is not on the first row alone")
    require(by_name["family"]["id"] == saved["family_id"], "family id changed")
    require(by_name["family"].get("sharingMode") == "whole_database",
            "family lost whole-database sharing")
    require(by_name["alpha"]["id"] == saved["alpha_id"], "alpha id changed")
    require(by_name["alpha"]["spec"] is None, "alpha gained an unexpected spec")
    require(by_name["work"]["id"] == saved["work_id"], "work id changed")
    require(by_name["work"].get("sharingMode") == "whole_database", "work lost whole-database sharing")
    require(by_name["graph"]["id"] == saved["graph_id"], "graph id changed")
    require(by_name["graph"].get("sharingMode") == "whole_database",
            "graph lost whole-database sharing")
    require(len(rows) == 6, "the database list has an unexpected row")
    require([row["name"] for row in rows] ==
            ["personal", "notes", "family", "alpha", "work", "graph"],
            "owned databases were not listed after personal")


def refuse(node, body, words):
    refused(lambda: node.call("/api/databases", body), words)


def cli_read(node, cli, selector, value):
    result = run_cli(node, cli, selector)
    require(result.returncode == 0, "lastdb get failed: " + result.stderr)
    got = json.loads(result.stdout)["results"][0]["fields"]["value"]
    require(got == value, f"lastdb --db {selector} read {got}")


def run_cmd(node, binary, *arguments):
    environment = {**os.environ, "LASTDB_HOME": str(node.home), "LASTDB_SOCKET_PATH": str(node.socket)}
    return subprocess.run([str(binary), *arguments], capture_output=True, text=True, timeout=60, env=environment)


def run_cli(node, cli, selector):
    return run_cmd(node, cli, "--db", selector, "get", "RecordById", "--key-hash", "one", "--json")


def check_cli_operations(node, cli, output, database_id):
    daemon_help = run_cmd(node, node.binary, "--help")
    require(daemon_help.returncode == 0 and "--share-owner-home" not in daemon_help.stdout,
            "the standalone publication flag is still available")
    share_help = run_cmd(node, cli, "share", "--help")
    subcommands = {line.split()[0] for line in share_help.stdout.splitlines() if line.strip()}
    require(share_help.returncode == 0 and {"accept", "link"} <= subcommands and "files" not in subcommands,
            "share --help subcommands drifted: " + share_help.stdout)
    listed = run_cmd(node, cli, "db", "list", "--json")
    require(listed.returncode == 0 and any(db["id"] == database_id for db in json.loads(listed.stdout)["databases"]),
            "db list missed the named database: " + listed.stderr)
    keys = run_cmd(node, cli, "--db", database_id, "get-keys", "RecordById", "--json")
    require(keys.returncode == 0 and [k["hash"] for k in json.loads(keys.stdout)["keys"]] == ["one"],
            "selected database get-keys failed: " + keys.stderr)
    request = output / "cli-mutate.json"
    request.write_text(json.dumps(mutation(
        "RecordById", {"hash": "cli-op"}, {"id": "cli-op", "bucket": "b1", "value": "via-cli"}, "create",
        alternates={"by_bucket": {"hash": "b1", "range": "cli-op"}}, expected={"type": "absent"},
    )))
    written = run_cmd(node, cli, "--db", database_id, "mutate", "--request-file", str(request))
    require(written.returncode == 0 and "record_revision" in json.loads(written.stdout),
            "selected database mutate failed: " + written.stderr)
    got = run_cmd(node, cli, "--db", database_id, "get", "RecordById", "--key-hash", "cli-op", "--json")
    require(got.returncode == 0 and json.loads(got.stdout)["results"][0]["fields"]["value"] == "via-cli",
            "selected database read missed CLI mutation: " + got.stderr)
    wrong = run_cmd(node, cli, "--db", MISSING_DATABASE, "mutate", "--request-file", str(request))
    require(wrong.returncode == 1 and "database is not registered" in wrong.stderr,
            "an unknown database selector must refuse the mutation before dispatch: " + wrong.stderr)
    clear_file(node, cli, output, database_id)


def clear_file(node, cli, output, database_id):
    """`lastdb mutate` links a file by path, then clears it with `"file": null`."""
    folder = output / "cli-file"
    folder.mkdir()
    (folder / "note.txt").write_text("keep this file where it is\n")
    created = mutation(
        "RecordById", {"hash": "cli-file"}, {"id": "cli-file", "bucket": "b1", "value": "with-file"},
        "create", alternates={"by_bucket": {"hash": "b1", "range": "cli-file"}}, expected={"type": "absent"},
    )
    request = folder / "create.json"
    request.write_text(json.dumps({"mutation": created, "file": {"source": "note.txt", "name": "note.txt"}}))
    written = run_cmd(node, cli, "--db", database_id, "mutate", "--request-file", str(request))
    require(written.returncode == 0, "mutate did not link a file: " + written.stderr)
    revision = json.loads(written.stdout)["record_revision"]
    got = run_cmd(node, cli, "--db", database_id, "get", "RecordById", "--key-hash", "cli-file", "--json")
    linked = json.loads(got.stdout)["results"][0].get("metadata", {}).get("file")
    require(got.returncode == 0 and isinstance(linked, dict) and linked.get("name") == "note.txt",
            "mutate did not link the file by path: " + got.stdout)
    replacement = mutation(
        "RecordById", {"hash": "cli-file"}, {"id": "cli-file", "bucket": "b1", "value": "with-file"},
        "replace", alternates={"by_bucket": {"hash": "b1", "range": "cli-file"}},
        expected={"type": "revision", "revision": revision},
    )
    clear = folder / "clear.json"
    clear.write_text(json.dumps({"mutation": replacement, "file": None}))
    cleared = run_cmd(node, cli, "--db", database_id, "mutate", "--request-file", str(clear))
    require(cleared.returncode == 0, "mutate did not clear a file: " + cleared.stderr)
    again = run_cmd(node, cli, "--db", database_id, "get", "RecordById", "--key-hash", "cli-file", "--json")
    require(again.returncode == 0 and "metadata" not in json.loads(again.stdout)["results"][0],
            "the cleared record still names a file: " + again.stdout)
