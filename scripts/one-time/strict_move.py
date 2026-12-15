#!/usr/bin/env python3
"""One-time move of a home of the old protocol (home format 16) to a build of the unified protocol.

Delete this file once no home runs a build of the old protocol.

The source is the build the primary and the alpha install run today: stable 0.23.104 or nightly
0.1.0-nightly.20261211.gf42f42d8d (home format 16, API 55, the old sync protocol). The target is a fresh home of a
unified-protocol build (home format 28 or later). The source is read as plain JSON over its owner socket and is never
written; the target is written through its normal calls. Run by hand, once per home
(decision-2026-12-12-first-strict-move-one-time-local-script); it is not part of the `lastdb` program.

  python3 strict_move.py precheck --source-socket OLD.sock
  python3 strict_move.py plan     --source-socket OLD.sock --target-socket NEW.sock
  python3 strict_move.py copy     --source-socket OLD.sock --target-socket NEW.sock --files-dir FILES --id-map MAP.json
  python3 strict_move.py verify   --source-socket OLD.sock --target-socket NEW.sock
  python3 strict_move.py apps     [--check]   # the apps folder, which lies outside the home

What it does, by database kind:
- The personal (default) database: copied into the new home's personal database.
- A database the home owns with no member and no public read: created on the new home under the same name, copied.
- A database the home owns that has members or public read: refused, by name, with its members and roles. With
  --accept-new-id it is copied like the others; the members must be shared with again by hand (the copy prints how).
- A database the home joined from someone else: not copied; its data stays with its owner. Listed with what to do.
- A database still restoring on the old home: refused; finish the restore on the old home first.

Every database gets a new id on the new home (the Unified id rule); nothing assumes an id is kept. `copy` writes the
id map (old id -> new id, one entry per database) to --id-map and prints it. Record keys are kept. A second `copy`
writes only what is missing and gets the same ids (the new id of an owned database comes from its old id).

`copy` and `verify` compare every schema, every record by key, and every file's bytes on both nodes, count them, and
exit 1 on any difference. Do not swap the homes unless both print VERIFIED.

Authors: the new home signs each copied record itself, so `created_by` and `updated_by` name the new home's node key
(the same key as before when the new home has the same identity.key or recovery phrase). The old values are kept
only in the old home; the copy counts the records whose authors change. No caller sets them.

LastDB Cloud: this script calls no backup route on either node and never erases anything. The old home's cloud
backup stays as it is until the owner deletes it. The new home starts its own backup, under the new ids, when it
connects. Standard library only.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

from strict_move_reads import wire_keys, wire_type  # noqa: E402
from strict_move_reads import (  # noqa: E402
    STRICT_API, call, catalog, database_rows, keys_of, selector, unified, version_info)
from strict_move_apps import tidy_apps  # noqa: E402
from strict_move_check import compare, new_counts, print_counts, write_id_map  # noqa: E402

READ_BATCH = 64
WRITE_BATCH = 100
WRITE_BYTES = 2_000_000


# The one-time copier stays standard-library only for use outside the checkout.
def records_read(schema, keys, db=None, file_dir=None):
    """A `/app/read` request for `keys` by key; with `file_dir` the node places each file there."""
    extra = {"file": True, "file_dir": str(file_dir)} if file_dir is not None else {}
    return {"reads": [{"schema": schema, "key": key_input(k), **extra, **selector(db)} for k in keys]}


def create_item(schema, key, record, file=None, inline_file=None):
    """One create mutation of a `/app/write` request."""
    return {"schema": schema, "op": "create", "key": key_input(key), "record": record,
            **({"file": file} if file else {}), **({"inline_file": inline_file} if inline_file else {})}


REQUESTS = {  # operation id -> builder of its request body
    "appsDeclareSchema": lambda name, definition: {"app_id": name.split("/")[0], "schema": definition},
    "databases": lambda database_id: {"action": "grants", "database": database_id},
    "databasesCreate": lambda name: {"name": name},
}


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


def key_input(key):
    return {"hash": key[0], **({"range": key[1]} if key[1] else {})}


def read_records(sock, schema, keys, files=None, db=None):
    """{key: (record, file_info, inline)} for `keys`; a file is written to `files` first."""
    out = {}
    for start in range(0, len(keys), READ_BATCH):
        chunk = keys[start:start + READ_BATCH]
        results = call(sock, "/app/read", records_read(schema, chunk, db))["results"]
        for key, result in zip(chunk, results):
            if "error" in result or len(result["records"]) != 1:
                raise RuntimeError(f"{schema} {key}: {result}")
            row = result["records"][0]
            info = None
            if row.get("file"):
                if files is None:
                    info = {"name": row["file"].get("name"), "media_type": row["file"].get("media_type"), "path": None}
                else:
                    fetched = call(sock, "/app/read", records_read(schema, [key], db, files))["results"][0]
                    if "error" in fetched or len(fetched["records"]) != 1:
                        raise RuntimeError(f"{schema} {key}: expected one record when fetching the file")
                    again = fetched["records"][0]
                    info = {"name": row["file"].get("name"), "media_type": row["file"].get("media_type"),
                            "path": (again.get("file") or {}).get("path")}
                    if not info["path"]:
                        raise RuntimeError(f"{schema} {key}: the file has no path on the source")
            out[key] = (row["record"], info, row.get("inline_file"))
    return out


def stage_inline(stage_dir, index, inline, schema, key):
    raw = base64.b64decode(inline["data"], validate=True)
    if len(raw) != inline.get("size") or hashlib.sha256(raw).hexdigest() != inline.get("sha256"):
        raise RuntimeError(f"{schema} {key}: inline file data differs from its marker")
    path = stage_dir / f"inline-{index}.bin"
    path.write_bytes(raw)
    link = {"path": str(path)}
    for field in ("name", "media_type"):
        if inline.get(field) is not None:
            link[field] = inline[field]
    return link


def write_all(sock, schema, rows, db=None):
    batch, size = [], 0
    with tempfile.TemporaryDirectory(prefix="lastdb-home-copy-inline-") as stage:
        stage_dir = Path(stage)
        for index, (key, (record, info, inline)) in enumerate(rows.items()):
            file = {k: v for k, v in info.items() if v} if info else None
            link = stage_inline(stage_dir, index, inline, schema, key) if inline and "data" in inline else None
            item = create_item(schema, key, record, file=file, inline_file=link)
            cost = len(json.dumps(item))
            if batch and (len(batch) >= WRITE_BATCH or size + cost > WRITE_BYTES):
                call(sock, "/app/write", {**selector(db), "mutations": batch})
                batch, size = [], 0
            batch.append(item)
            size += cost
        if batch:
            call(sock, "/app/write", {**selector(db), "mutations": batch})


def split_databases(sock):
    """(default row, owned non-default rows, joined rows). A joined row names its publisher."""
    rows = database_rows(sock)
    default = next((d for d in rows if d.get("default")), None)
    owned = [d for d in rows if not d.get("default") and not d.get("publisher")]
    joined = [d for d in rows if not d.get("default") and d.get("publisher")]
    return default, owned, joined


def precheck(src):
    """Read-only: count the records that hold a file or an inline file, schema by schema, in every owned database."""
    total = {"records": 0, "files": 0, "inline_files": 0, "inline_files_without_data": 0}
    _, owned, _ = split_databases(src)
    for db in [None] + [d["id"] for d in owned]:
        for name in sorted(catalog(src, db)):
            keys = keys_of(src, name, db)
            found = {"files": 0, "inline_files": 0, "without_data": 0}
            for start in range(0, len(keys), 640):
                for _, info, inline in read_records(src, name, keys[start:start + 640], db=db).values():
                    found["files"] += bool(info)
                    found["inline_files"] += bool(inline)
                    found["without_data"] += bool(inline and "data" not in inline)
            total["records"] += len(keys)
            total["files"] += found["files"]
            total["inline_files"] += found["inline_files"]
            total["inline_files_without_data"] += found["without_data"]
            if found["files"] or found["inline_files"]:
                print(f"{name}: {len(keys)} records, {found['files']} with a file, {found['inline_files']} with an inline file", flush=True)
    print(json.dumps(total, sort_keys=True), flush=True)
    return 1 if total["inline_files_without_data"] else 0


def members_of(sock, row):
    """Who follows an owned database by its id: `{node_key, role}` per grant in force, and 'any' for public read."""
    try:
        reply = call(sock, "/app/x/databases", REQUESTS["databases"](row["id"]))
    except RuntimeError as error:
        if "no_cloud_account" in str(error):  # a node with no cloud account cannot share: nobody follows its databases
            return []
        raise
    found = [{"node_key": m["nodeKey"], "role": m.get("role")} for m in reply.get("members") or []]
    return found + ([{"node_key": "any", "role": reply.get("any")}] if reply.get("any") else [])


def target_database(dst, row, mode):
    """The id of the owned database on the target that matches the source row by name; `copy` creates it."""
    for there in database_rows(dst):
        if there.get("name") == row.get("name") and not there.get("default") and not there.get("owner"):
            return there["id"]
    if mode != "copy":
        return None
    made = call(dst, "/api/databases", REQUESTS["databasesCreate"](row["name"]), {"Idempotency-Key": row["id"]})
    return made["database"]["id"]


def copy_database(args, src, dst, sdb, ddb, label, files, report):
    """One database: schemas, then records. Returns (records moved, problems). `sdb` and `ddb` are None for the default."""
    wanted = catalog(src, sdb)
    if args.mode == "copy":
        for name, row in wanted.items():
            call(dst, "/api/apps/declare-schema",
                 {**selector(ddb), **REQUESTS["appsDeclareSchema"](name, strict_definition(name, row["definition"]))})
    if args.mode != "plan":
        placed = catalog(dst, ddb)
        for name, row in wanted.items():
            if placed.get(name, {}).get("field_keys") != row.get("field_keys"):
                raise RuntimeError(f"{name}: the target holds other marked fields")
    problems, moved = [], 0
    for name in sorted(wanted):
        keys = keys_of(src, name, sdb)
        have = set(keys_of(dst, name, ddb)) if args.mode != "plan" and (ddb or sdb is None) else set()
        entry = report["schemas"][label + name] = {"source": len(keys), "target": len(have)}
        if args.mode == "plan":
            continue
        if args.mode == "copy":
            todo = [k for k in keys if k not in have]
            for start in range(0, len(todo), 640):
                rows = read_records(src, name, todo[start:start + 640], files, sdb)
                if any(inline and "data" not in inline for _, _, inline in rows.values()) and not args.skip_inline:
                    raise RuntimeError(f"{name}: records hold an inline file; the source read gave no bytes")
                write_all(dst, name, rows, ddb)
                moved += len(rows)
            entry["copied"] = len(todo)
        have = set(keys_of(dst, name, ddb))
        entry["target"] = len(have)
        if have != set(keys):
            problems.append(f"{label}{name}: keys differ (source {len(keys)}, target {len(have)})")
    return moved, problems


def database_kinds(src, args, report):
    """(units to copy, failed lines, id map entries, not copied entries). A unit is (label, old id or None, name, followers)."""
    default, owned, joined = split_databases(src)
    units, failed, entries, not_copied = [], [], [], []
    for d in joined:
        name = d.get("name") or d["id"]
        rejoin = f"accept a new invitation to {name} from the publisher, in the app you share with"
        report["joined_databases"].append({"id": d["id"], "name": d.get("name"), "publisher": d["publisher"], "rejoin": rejoin})
        not_copied.append({"name": name, "old_id": d["id"], "kind": "joined", "publisher": d["publisher"],
                           "action": f"its data stays with the publisher; {rejoin}"})
        print(f"NOT COPIED: database {name} is joined from {d['publisher']}; its data stays with the publisher. "
              f"To join it again: {rejoin}", flush=True)
    rows = ([("(default)", default, "personal")] if default else []) + [(d.get("name") or d["id"], d, "owned") for d in owned]
    for name, row, kind in rows:
        try:
            if row.get("state") not in (None, "ready"):
                raise RuntimeError(f"it is {row.get('state')} on the old home; let it finish there, then run the copy again")
            followers = members_of(src, row) if args.mode != "verify" else []
            if followers and not args.accept_new_id:
                shown = ", ".join(f"{m['node_key'][:12]} ({m['role']})" for m in followers)
                raise RuntimeError(f"it has members ({len(followers)}: {shown}) and every database gets a new id on the new home, "
                                   "so they would lose it. Nothing was copied for it. To copy it anyway, run again with "
                                   "--accept-new-id, then share the new database with each member again by hand")
            units.append((name, row["id"], kind, followers))
        except Exception as error:  # one database is refused alone; the rest still run, the exit code is 1
            failed.append(f"{name}: {error}")
            not_copied.append({"name": name, "old_id": row["id"], "kind": kind, "action": str(error)})
            print(f"FAILED database {name}: {error}", flush=True)
    return units, failed, entries, not_copied


def run(args):
    if args.mode == "apps":
        return tidy_apps(args)
    if args.mode == "precheck":
        version_info(args.source_socket)  # the app routes of the source are named by its app API version
        return precheck(args.source_socket)
    started = time.monotonic()
    src, dst = args.source_socket, args.target_socket
    versions = [version_info(src), version_info(dst)]
    if unified(src, versions[0]):
        sys.exit(f"the source speaks API {versions[0]['api_version']}: it is not a build of the old protocol, so use its `lastdb home` instead")
    if not unified(dst, versions[1]):
        sys.exit(f"the target speaks API {versions[1]['api_version']}: it must be a build of the unified protocol")
    report = {"source_api": versions[0]["api_version"], "target_api": versions[1]["api_version"], "schemas": {},
              "joined_databases": [], "database_ids": {}}
    units, failed, entries, not_copied = database_kinds(src, args, report)
    report["databases"] = [name for name, *_ in units]
    files = Path(args.files_dir) if args.files_dir else None
    if files:
        files.mkdir(mode=0o700, parents=True, exist_ok=True)
    target_default = next((d["id"] for d in database_rows(dst) if d.get("default")), None)
    problems, moved, counts = [], 0, new_counts()
    for name, old_id, kind, followers in units:
        label = "" if kind == "personal" else f"[{name}] "
        try:
            ddb = None if kind == "personal" else target_database(dst, {"id": old_id, "name": name}, args.mode)
            new_id = target_default if kind == "personal" else ddb
            report["database_ids"][name] = {"source": old_id, "target": new_id, "members": [m["node_key"] for m in followers]}
            entries.append({"name": name, "kind": kind, "old_id": old_id, "new_id": new_id, "members": followers})
            if kind != "personal" and ddb is None and args.mode != "plan":
                raise RuntimeError("the target holds no database with this name")
            if followers and ddb:
                print(f"NEW ID: database {name} has {len(followers)} member(s). Old id {old_id}, new id {ddb}. After the swap, "
                      "share the new database with each member again by hand (their node keys and roles are in the id map)",
                      flush=True)
            sdb = None if kind == "personal" else old_id
            did, bad = copy_database(args, src, dst, sdb, ddb, label, files, report)
            moved += did
            problems += bad
            if args.mode in ("copy", "verify") and not bad:
                problems += compare(src, dst, sdb, ddb, label, counts)
                counts["databases"] += 1
        except Exception as error:  # one database fails alone; the rest still run, the exit code is 1
            failed.append(f"{name}: {error}")
            print(f"FAILED database {name}: {error}", flush=True)
    problems += [f"database {f}" for f in failed]
    if args.mode in ("copy", "verify"):
        report["verified"] = print_counts(counts, problems)
    if args.mode == "copy":
        write_id_map(args.id_map, entries, not_copied, versions=(versions[0]["api_version"], versions[1]["api_version"]))
    report.update(records_total=sum(s["source"] for s in report["schemas"].values()), records_copied=moved,
                  seconds=round(time.monotonic() - started, 2), problems=problems)
    if moved:
        report["records_per_second"] = round(moved / max(report["seconds"], 0.001), 1)
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=1, sort_keys=True))
    print(json.dumps({k: v for k, v in report.items() if k != "schemas"}, sort_keys=True), flush=True)
    if failed:
        print("INCOMPLETE: these databases were not copied: " + "; ".join(failed), flush=True)
    return 1 if problems else 0


def main():
    parser = argparse.ArgumentParser(prog="strict_move.py", description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["precheck", "plan", "copy", "verify", "apps"])
    parser.add_argument("--source-socket")
    parser.add_argument("--target-socket", default="")
    parser.add_argument("--files-dir", help="where file bytes are placed (copy needs it); keep it while records name them")
    parser.add_argument("--skip-inline", action="store_true")
    parser.add_argument("--accept-new-id", action="store_true",
                        help="copy owned databases that have members too; they get a new id like every database, and each member must be shared with again by hand")
    parser.add_argument("--id-map", help="copy: where the id map (old database id -> new database id) is written")
    parser.add_argument("--report")
    parser.add_argument("--apps-root", help="apps: the apps folder (default $LASTDB_APPS_ROOT or ~/.local/share/lastdb-apps)")
    parser.add_argument("--check", action="store_true", help="apps: report only, change nothing")
    args = parser.parse_args()
    if args.mode == "apps":
        sys.exit(run(args))
    if not args.source_socket:
        sys.exit(f"{args.mode} needs --source-socket")
    if args.mode != "precheck" and (not args.target_socket or os.path.realpath(args.source_socket) == os.path.realpath(args.target_socket)):
        sys.exit("name a target socket other than the source")
    if args.mode == "copy" and not args.id_map:
        sys.exit("copy needs --id-map: the file the id map (old database id -> new database id) is written to")
    if args.mode == "copy" and not args.files_dir:
        sys.exit("copy needs --files-dir: a lasting folder for the bytes of records' files")
    sys.exit(run(args))


if __name__ == "__main__":
    main()
