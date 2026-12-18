"""Synthetic move fixtures and independent checks of the homes read through their public routes."""
import base64
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import tempfile

from benchmarks.node import Node
from home_copy_proof import declare
from home_copy_strict import old_declare_form, one_time_copy, strict_move_reads
from previous_build import PreviousBuildNode, database_route
from record_runs import require
import v1_records as v1

APP = "moveproof"
EXTRA, SHARED = "move-extra", "move-shared"


def people(ids):
    """Bindings on the personal home reference two different owned databases."""
    return {
        ("people/Person", "contact", None): {"display_name": "Ada"},
        ("people/SharingRequest", "example", None): {"request": '{"state":"pending"}'},
        ("people/DatabaseApp", "DemoOrg", "example"): {"database_id": ids[EXTRA], "command": "example"},
        ("people/DatabaseSetup", "shared-albums:1:demo", None): {"database_id": ids[EXTRA], "ready": True},
        ("people/Circle", "circles", "friends"): {
            "circle_id": "friends", "name": "Friends", "members": "[]",
            "links": json.dumps({ids[SHARED]: "read"}, separators=(",", ":")),
        },
    }


def seed_people(node, ids):
    fields = people(ids)
    items = []
    for (name, h, r), record in fields.items():
        primary = {"kind": "hash_range", "range_type": "string"} if r else {"kind": "hash"}
        schema = v1.contract.declared_schema(
            name.split("/")[1], {"primary": primary},
            {key: "boolean" if isinstance(value, bool) else "string" for key, value in record.items()},
            {key: f"home copy {key}" for key in record})
        node.call("/api/apps/declare-schema", {"app_id": "people", "schema": old_declare_form(node, schema)})
        items.append(v1.create_item(name, v1.contract.key(h, r), record))
    v1.write_items(node, items)
    return {name: 1 for name, _, _ in fields}


def schemas(node, database, cross_version):
    """Use the full definition on restore, normalizing old type names only across the protocol change."""
    path, _ = database_route(node, "GET", strict_move_reads.SCHEMAS, database)
    found = {}
    for row in node.call(path)[0]["schemas"]:
        name = row["name"]
        if not name.startswith((f"{APP}/", "people/")):
            continue
        definition = row["definition"]
        require(definition and name not in found, f"{name}: missing or duplicate definition")
        if cross_version:
            # Old and new builds compute different identity hashes and serialize different type names.
            definition = strict_move_reads.strict_definition(name, definition)
        found[name] = (definition, row.get("field_keys") or {}, row.get("owner_app_id"))
    return found


def attachment(info, inline):
    if info is None:
        return None
    if inline:
        data = base64.b64decode(info["data"], validate=True)
        digest = info.get("blob_id", info.get("sha256"))
        require(hashlib.sha256(data).hexdigest() == digest, "the inline bytes disagree with their content id")
    else:
        data = Path(info["path"]).read_bytes()
    require(len(data) == info["size"], "the attachment length differs from its marker")
    return info.get("name"), info.get("media_type"), info["size"], data


def alternate_keys(node, schema, database, records):
    """One page per tag is enough even for the largest group in these fixtures."""
    groups = {}
    for (name, h, r), record in records.items():
        if name == schema:
            groups.setdefault(record["record"]["tag"], []).append((h, r))
    groups.setdefault("absent", [])
    reads = [v1.range_read(schema, {"hash": tag}, via="tag", keys_only=True, limit=200, database=database)
             for tag in groups]
    for tag, page in zip(groups, v1.read_all(node, reads)):
        got = [(key["hash"], key.get("range")) for key in page["keys"]]
        require(not page.get("next_cursor") and sorted(got) == sorted(groups[tag]),
                f"{schema}: alternate key membership differs for tag {tag}")


def contents(node, database, files, cross_version):
    found = {}
    definitions = schemas(node, database, cross_version)
    for schema in definitions:
        keys, cursor = [], None
        while True:
            page = v1.read_items(node, [v1.key_list(schema, limit=200, cursor=cursor, database=database)])[0]
            keys += [(k["hash"], k.get("range")) for k in page["keys"]]
            cursor = page.get("next_cursor")
            if not cursor:
                break
        require(len(set(keys)) == len(keys), f"{schema}: repeated primary keys")
        with tempfile.TemporaryDirectory(prefix="move-read-", dir=files) as folder:
            reads = [v1.point(schema, v1.contract.key(h, r), file=True, file_dir=folder, database=database)
                     for h, r in keys]
            for (h, r), page in zip(keys, v1.read_all(node, reads)):
                require(len(page["records"]) == 1, f"{schema} {h} {r}: expected one record")
                row = page["records"][0]
                require((row["key"]["hash"], row["key"].get("range")) == (h, r), f"{schema}: wrong primary key")
                require(row.get("created_by") and row.get("updated_by"), f"{schema}: missing author at {(h, r)}")
                found[(schema, h, r)] = {
                    "record": row["record"], "file": attachment(row.get("file"), False),
                    "inline_file": attachment(row.get("inline_file"), True),
                    "created_by": row["created_by"], "updated_by": row["updated_by"],
                }
        if getattr(node, "contract_bound", True) and schema in (f"{APP}/Item", f"{APP}/Ranged"):
            alternate_keys(node, schema, database, found)
    return definitions, found


def equal_homes(old, new, old_ids, new_ids, files, what):
    """Check the copy, then compare the complete candidate definitions and attachments after restore."""
    counts = {"databases": 0, "schemas": 0, "records": 0, "files": 0, "inline_files": 0, "people_records": 0}
    cross_version = old.api_version != new.api_version
    for name, old_id in old_ids.items():
        default = name == "(default)"
        before, a = contents(old, None if default else old_id, files, cross_version)
        after, b = contents(new, None if default else new_ids[name], files, cross_version)
        require(before == after, f"{what}: {name}: schema definitions differ ({before} vs {after})")
        require(set(a) == set(b), f"{what}: {name}: keys differ ({len(a)} vs {len(b)})")
        if default and SHARED in old_ids:
            for ids, records in ((old_ids, a), (new_ids, b)):
                for key, expected in people(ids).items():
                    require(records[key]["record"] == expected, f"{what}: {key} differs from the People fixture")
            # Compare all other properties including the authors of the relinked records.
            for key, expected in people(new_ids).items():
                a[key]["record"] = expected
        for key in a:
            require(a[key] == b[key], f"{what}: {name} {key}: differs")
        counts["databases"] += 1
        counts["schemas"] += len(before)
        counts["records"] += len(a)
        counts["people_records"] += sum(key[0].startswith("people/") for key in a)
        counts["files"] += sum(row["file"] is not None for row in a.values())
        counts["inline_files"] += sum(row["inline_file"] is not None for row in a.values())
    return counts


def check_author_reassignment(previous, args, work):
    """Two additional disposable offline homes with distinct identities, never connected to the relay."""
    source_dir, target_dir = work / "foreign-writer", work / "different-owner"
    source_dir.mkdir()
    target_dir.mkdir()
    with ExitStack() as stack:
        source = PreviousBuildNode(previous["daemon"], previous["source_git_oid"], source_dir,
                                   version_marker=previous["version"])
        stack.callback(source.close)
        target = Node(Path(args.daemon), args.revision, target_dir, version_marker=getattr(args, "version_marker", None))
        stack.callback(target.close)
        source.start()
        target.start()
        declare(source, APP, "Note", ["body"])
        schema, record = f"{APP}/Note", {"body": "offline copy"}
        v1.write_items(source, [v1.create_item(schema, "note", record)])
        counts = one_time_copy(source, target, "copy", work / "writer-files", work / "writers.json")["verified"]

        def author(node):
            row, = v1.read_items(node, [v1.point(schema, "note")])[0]["records"]
            require(row["record"] == record and row["created_by"] == row["updated_by"] and row["created_by"],
                    "offline copy changed fields or omitted the writer")
            return row["created_by"]

        before, after = author(source), author(target)
        require(before != after and counts["authors_now_owner"] == 1 and counts["former_authors"] == [before],
                "offline copy did not report the original writer and reassignment to the new owner")
        print("Separate offline copy to a different identity reassigned both author fields and reported the former writer.",
              flush=True)
        return {"records": 1, "authors_now_owner": 1, "former_authors": 1}
