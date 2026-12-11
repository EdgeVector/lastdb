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
import v1_records as v1  # noqa: E402
from record_runs import (  # noqa: E402
    BY_BUCKET, FIELDS, MISSING_DATABASE, definition, refused, require,
    require_hex32_id, system_seed,
)


def prepare(node, cli, output):
    require(read_value(node, None) == "v3", "personal key one changed before named databases")
    refuse(node, {"name": "personal"}, "invalid database name")
    # A database has no kind: a create that names one is refused, whatever it names.
    refuse(node, {"name": "notes", "kind": "personal"}, "unknown field kind")
    refuse(node, {"name": "notes", "kind": "shareable"}, "unknown field kind")
    # A node keeps no sharing spec: a create takes none, and no route binds one.
    refuse(node, {"name": "notes", "spec": {"name": "notes", "version": 1}}, "unknown field spec")
    refuse(node, {"name": "social", "spec": None}, "unknown field spec")
    # `sharingMode` is an unknown member of a create, whatever its value.
    refuse(node, {"name": "draft", "sharingMode": "filtered"}, "invalid database name")
    refuse(node, {"name": "draft", "sharingMode": "whole_database"}, "invalid database name")
    notes = create(node, "notes")
    family = create(node, "family")
    alpha = create(node, "alpha")
    work = create(node, "work")
    graph = create(node, "graph")
    refuse(node, {"name": "family"}, "already registered")
    personal_id = owner_id(node)
    refused(lambda: node.call("/api/databases/spec", {"id": alpha["id"], "spec": None}, check=False), "HTTP 404")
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
    # The refusal is the whole request (exit 1) or the one read item (exit 0, item error).
    refusal = wrong.stderr if wrong.returncode else json.dumps(json.loads(wrong.stdout)["results"][0].get("error"))
    require("database is not registered" in refusal,
            "an unknown database selector read personal data: " + wrong.stdout + wrong.stderr)
    check_cli_operations(node, cli, output, saved["notes_id"])
    print("Named databases survived restart with the same ids and isolated values", flush=True)


def create(node, name):
    database = node.call("/api/databases", v1.contract.build("CreateDatabaseRequest", name=name))[0]["database"]
    require(database["name"] == name and database["default"] is False, "create returned the wrong row")
    require(no_kind(database) and database["may"]["write"] is True and database["state"] == "ready",
            "create was not ready: " + repr(database))
    require_hex32_id(database["id"])
    return database


def install(node, database_id):
    schema = definition("RecordById", "Hash", FIELDS, description_prefix="Named database example ",
                        field_keys=BY_BUCKET)
    system_seed(node, schema, database_id)


PLACED_SCHEMA = "demo/CircleNote"
PLACED_NOTE = "placed in the named database"


def place_named_schema(node, database_id):
    """Place one app schema in an owned database and write one record of it there."""
    schema = definition(PLACED_SCHEMA, "Hash", ["id", "note"], description_prefix="Named database ")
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
        database=database_id,
    )])


def read_value(node, database):
    options = {} if database is None else {"database": database}
    rows = v1.read_items(node, [v1.point("RecordById", {"hash": "one"}, **options)])[0]["records"]
    require(len(rows) == 1, f"{database or 'personal'} returned {len(rows)} rows for key one")
    return rows[0]["record"]["value"]


def owner_id(node):
    rows = node.call("/api/databases")[0]["databases"]
    owner = rows[0]
    require(owner["name"] == "personal" and owner["default"] is True,
            "the first row is no longer the default database")
    return owner["id"]


def no_kind(row):
    """A row says what this node may do in the database. It names no kind of database."""
    return not {"kind", "access", "selfAccess", "sharingMode", "spec"} & set(row)


def check_list(node, saved):
    rows = node.call("/api/databases")[0]["databases"]
    by_name = {row["name"]: row for row in rows}
    require(by_name["personal"]["id"] == saved["personal_id"], "personal id changed")
    notes = by_name["notes"]
    require(notes["id"] == saved["notes_id"], "notes lost its registration")
    require(all(no_kind(row) for row in rows) and [row["default"] for row in rows] == [True] + [False] * 5,
            "a row names a kind, or the default flag is not on the first row alone")
    require(by_name["family"]["id"] == saved["family_id"], "family id changed")
    require(by_name["alpha"]["id"] == saved["alpha_id"], "alpha id changed")
    require(by_name["work"]["id"] == saved["work_id"], "work id changed")
    require(by_name["graph"]["id"] == saved["graph_id"], "graph id changed")
    require(len(rows) == 6, "the database list has an unexpected row")
    require([row["name"] for row in rows] ==
            ["personal", "notes", "family", "alpha", "work", "graph"],
            "owned databases were not listed after personal")


def refuse(node, body, words):
    refused(lambda: node.call("/api/databases", body, check=False), words)


def cli_read(node, cli, selector, value):
    result = run_cli(node, cli, selector)
    require(result.returncode == 0, "lastdb get failed: " + result.stderr)
    got = json.loads(result.stdout)["results"][0]["fields"]["value"]
    require(got == value, f"lastdb --db {selector} read {got}")


def run_cmd(node, binary, *arguments, stdin=None):
    environment = {**os.environ, "LASTDB_HOME": str(node.home), "LASTDB_SOCKET_PATH": str(node.socket)}
    return subprocess.run([str(binary), *arguments], capture_output=True, text=True, timeout=60, env=environment,
                          input=stdin)


def cli_call(node, cli, command, request):
    """`lastdb read` or `lastdb write` with one contract request on stdin."""
    return run_cmd(node, cli, command, "-", stdin=json.dumps(request))


def run_cli(node, cli, selector):
    request = v1.contract.read_request([v1.point("RecordById", {"hash": "one"}, database=selector)])
    return cli_call(node, cli, "read", request)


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
    keys = cli_call(node, cli, "read", v1.contract.read_request([v1.key_list("RecordById", database=database_id)]))
    require(keys.returncode == 0 and [k["hash"] for k in json.loads(keys.stdout)["results"][0]["keys"]] == ["one"],
            "selected database key list failed: " + keys.stderr)
    request = v1.contract.write_request([v1.create_item(
        "RecordById", {"hash": "cli-op"}, {"id": "cli-op", "bucket": "b1", "value": "via-cli"}, database=database_id,
    )])
    written = cli_call(node, cli, "write", request)
    require(written.returncode == 0 and len(json.loads(written.stdout)["revisions"]) == 1,
            "selected database write failed: " + written.stderr)
    got = cli_call(node, cli, "read", v1.contract.read_request(
        [v1.point("RecordById", {"hash": "cli-op"}, database=database_id)]))
    require(got.returncode == 0 and json.loads(got.stdout)["results"][0]["records"][0]["record"]["value"] == "via-cli",
            "selected database read missed the CLI write: " + got.stderr)
    wrong_request = v1.contract.write_request([v1.create_item(
        "RecordById", {"hash": "cli-op"}, {"id": "cli-op", "bucket": "b1", "value": "via-cli"},
        database=MISSING_DATABASE,
    )])
    wrong = cli_call(node, cli, "write", wrong_request)
    require(wrong.returncode == 1 and "database is not registered" in wrong.stderr,
            "an unknown database selector must refuse the write: " + wrong.stderr)
    clear_file(node, cli, output, database_id)


def clear_file(node, cli, output, database_id):
    """`lastdb write` links a file by path, then clears it with `"file": null`."""
    folder = output / "cli-file"
    folder.mkdir()
    note = folder / "note.txt"
    note.write_text("keep this file where it is\n")
    created = v1.create_item(
        "RecordById", {"hash": "cli-file"}, {"id": "cli-file", "bucket": "b1", "value": "with-file"},
        database=database_id, file=v1.contract.build("FileLink", path=str(note), name="note.txt"),
    )
    written = cli_call(node, cli, "write", v1.contract.write_request([created]))
    require(written.returncode == 0, "write did not link a file: " + written.stderr)
    revision = json.loads(written.stdout)["revisions"][0]
    read = v1.contract.read_request([v1.point("RecordById", {"hash": "cli-file"}, database=database_id)])
    got = cli_call(node, cli, "read", read)
    linked = json.loads(got.stdout)["results"][0]["records"][0].get("file")
    require(got.returncode == 0 and isinstance(linked, dict) and linked.get("name") == "note.txt",
            "write did not link the file by path: " + got.stdout)
    replacement = v1.replace_item(
        "RecordById", {"hash": "cli-file"}, {"id": "cli-file", "bucket": "b1", "value": "with-file"}, revision,
        database=database_id,
    )
    replacement["file"] = None
    cleared = cli_call(node, cli, "write", v1.contract.write_request([replacement]))
    require(cleared.returncode == 0, "write did not clear a file: " + cleared.stderr)
    again = cli_call(node, cli, "read", read)
    require(again.returncode == 0 and json.loads(again.stdout)["results"][0]["records"][0]["file"] is None,
            "the cleared record still names a file: " + again.stdout)


def cli_read(node, cli, selector, value):
    result = run_cli(node, cli, selector)
    require(result.returncode == 0, "lastdb read failed: " + result.stderr)
    got = json.loads(result.stdout)["results"][0]["records"][0]["record"]["value"]
    require(got == value, f"lastdb read of database {selector} returned {got}")
