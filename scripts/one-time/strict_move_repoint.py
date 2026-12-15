"""The `apps --id-map` part of strict_move.py: point installed apps at the new database ids. Delete with it.

Every database has a new id after the move. Apps keep database ids in three kinds of place; this step names no app
and reads no app's source, it looks only where LastDB itself puts ids or where an id literally sits:

1. LastDB's per-database app data folder. When an app is bound to a database (`lastdb --db <id> app run`, or the
   app_bind extension), the node gives it `<app data>/databases/<database id>/` (exec/app_data.rs `bound_dir`). The
   layout is LastDB's, so this step renames `databases/<old id>` to `databases/<new id>` for each copied database.
   A `<new id>` folder that holds nothing but an empty `tmp` (a bind made after the move) is replaced; one that holds
   anything else is a problem and nothing of that app changes.
2. Any other file in `<apps root>/<app>/data` whose name or bytes hold an old id. It is reported with its path and
   the database, and NOT changed: the file is the app's, and only the app knows what the id means there.
3. With --target-socket (the new node), every record of every copied database is read by key once, and each field
   that holds an old id is reported by app, schema, field and count. Records belong to their app: the app rewrites
   them through its own commands, driven by the id map. This step never writes a record.

An id of a database that was not copied (joined from someone else) is reported, not renamed: that database gets a new
id only when its owner invites the home again. --check changes nothing. Standard library only.
"""
import json
import os
from pathlib import Path
import re
import shutil

from strict_move_check import ID_MAP_KIND, read_rows
from strict_move_reads import catalog, database_rows, keys_of, version_info

HEX64 = re.compile(r"^[0-9a-f]{64}$")
DATA = "data"
SCOPES = "databases"
MAX_SCANNED_FILE = 16 * 1024 * 1024


def load_id_map(path):
    """({old id: (name, new id)} of copied databases, {old id: name} of databases not copied)."""
    body = json.loads(Path(path).read_text())
    if body.get("kind") != ID_MAP_KIND:
        raise SystemExit(f"{path}: not an id map (kind {body.get('kind')!r}, expected {ID_MAP_KIND})")
    moved, kept = {}, {}
    for entry in body.get("databases") or []:
        old, new = entry.get("old_id"), entry.get("new_id")
        if not (isinstance(old, str) and HEX64.match(old) and isinstance(new, str) and HEX64.match(new)):
            raise SystemExit(f"{path}: database {entry.get('name')!r} has no 64-hex old and new id: {entry!r}")
        moved[old] = (entry["name"], new)
    for entry in body.get("not_copied") or []:
        if isinstance(entry.get("old_id"), str) and HEX64.match(entry["old_id"]):
            kept[entry["old_id"]] = entry.get("name") or "?"
    return moved, kept


def only_empty_tmp(folder):
    names = os.listdir(folder)
    return all(n == "tmp" for n in names) and all(not os.listdir(folder / n) for n in names)


def move_scopes(app, scopes, moved, kept, check, out):
    """Rename `databases/<old id>` to `databases/<new id>`. Appends to `out` (one dict per folder)."""
    for folder in sorted(p for p in scopes.iterdir() if p.is_dir() and not p.is_symlink()):
        old = folder.name
        if old in kept:
            out["actions"].append(f"{app}: {folder} belongs to {kept[old]!r}, a database joined from someone else and "
                                  "not copied; keep it until the owner invites this home again, then point the app at "
                                  "the new id")
            continue
        if old not in moved:
            continue
        name, new = moved[old]
        target = scopes / new
        row = {"app": app, "database": name, "from": str(folder), "to": str(target)}
        if target.exists():
            if not only_empty_tmp(target):
                out["problems"].append(f"{app}: both {folder} and {target} hold data for {name!r}; nothing of {app} "
                                       "changed. Merge them by hand, then run this step again")
                continue
            row["replaced_empty"] = True
        if not check:
            if target.exists():
                shutil.rmtree(target)
            os.rename(folder, target)
            row["done"] = True
        out["moved_folders"].append(row)


def scan_files(app, data, ids, out):
    """Report every file or folder under `data` whose name or bytes hold an id of `ids`. Changes nothing."""
    needles = {old.encode(): old for old in ids}
    for base, dirs, files in os.walk(data, followlinks=False):
        for entry in dirs + files:
            path = Path(base) / entry
            if Path(base) == data / SCOPES and entry in ids:
                continue  # the per-database folder itself: renamed by move_scopes, or reported there
            for old in ids:
                if old in entry:
                    out["files"].append({"app": app, "path": str(path), "where": "name", "old_id": old})
        for entry in files:
            path = Path(base) / entry
            try:
                if path.is_symlink() or path.stat().st_size > MAX_SCANNED_FILE:
                    continue
                raw = path.read_bytes()
            except OSError as error:
                out["problems"].append(f"{app}: {path} cannot be read: {error}")
                continue
            for needle, old in needles.items():
                if needle in raw:
                    out["files"].append({"app": app, "path": str(path), "where": "content", "old_id": old,
                                         "count": raw.count(needle)})


def scan_records(sock, moved, out):
    """Every record of every copied database on the new node, read by key once: report fields holding an old id."""
    version_info(sock)
    ids = list(moved)
    hits = {}
    current = {d["id"]: d for d in database_rows(sock)}
    for old, (name, new) in sorted(moved.items(), key=lambda item: item[1][0]):
        row = current.get(new)
        if row is None:
            out["problems"].append(f"records: the new node has no database {name!r} with id {new}")
            continue
        db = None if row.get("default") else new
        for schema in sorted(catalog(sock, db)):
            keys = keys_of(sock, schema, db)
            for key, found in read_rows(sock, schema, keys, db).items():
                fields = dict(found.get("record") or {})
                fields["(key)"] = list(key)
                for field, value in fields.items():
                    text = value if isinstance(value, str) else json.dumps(value)
                    for held in ids:
                        if held in text:
                            slot = (schema.split("/", 1)[0], schema, field, name, moved[held][0])
                            hits.setdefault(slot, []).append(list(key))
                out["records_read"] += 1
    for (app, schema, field, database, names), keys in sorted(hits.items()):
        out["records"].append({"app": app, "schema": schema, "field": field, "database": database,
                               "names_old_id_of": names, "count": len(keys), "keys": keys[:5]})


def repoint_apps(args, root):
    """The id-map part of the `apps` step. Returns its report."""
    moved, kept = load_id_map(args.id_map)
    out = {"id_map": str(args.id_map), "moved_folders": [], "files": [], "records": [], "records_read": 0,
           "actions": [], "problems": []}
    apps = sorted(p for p in root.iterdir() if p.is_dir() and not p.is_symlink()) if root.is_dir() else []
    for folder in apps:
        data = folder / DATA
        if not data.is_dir() or data.is_symlink():
            continue
        if (data / SCOPES).is_dir():
            move_scopes(folder.name, data / SCOPES, moved, kept, args.check, out)
        scan_files(folder.name, data, set(moved) | set(kept), out)
    if args.target_socket:
        scan_records(args.target_socket, moved, out)
    for hit in out["files"]:
        name = moved.get(hit["old_id"], (kept.get(hit["old_id"]), None))
        new = f"new id {name[1]}" if name[1] else "not copied: no new id until its owner invites this home again"
        out["actions"].append(f"{hit['app']}: {hit['path']} holds the old id of {name[0]!r} in its {hit['where']} "
                              f"({new}); the app must point it at the new id")
    for hit in out["records"]:
        out["actions"].append(f"{hit['app']}: {hit['count']} record(s) of {hit['schema']} hold the old id of "
                              f"{hit['names_old_id_of']!r} in field {hit['field']} (database {hit['database']!r}); "
                              "the app must rewrite them through its own commands, from the id map")
    if not args.target_socket:
        out["actions"].append("records were not read: give --target-socket (the new node) to list the records that "
                              "still hold an old id")
    return out


def print_repoint(out):
    for row in out["moved_folders"]:
        verb = "MOVED" if row.get("done") else "WOULD MOVE"
        print(f"{verb}: {row['app']} {row['database']}: {row['from']} -> {row['to']}", flush=True)
    for line in out["actions"]:
        print(f"APP ACTION: {line}", flush=True)
    for line in out["problems"]:
        print(f"PROBLEM: {line}", flush=True)
    left = len(out["files"]) + len(out["records"]) + sum(1 for r in out["moved_folders"] if not r.get("done"))
    print(f"REPOINT: {sum(1 for r in out['moved_folders'] if r.get('done'))} folder(s) moved, {len(out['files'])} "
          f"file(s) and {sum(r['count'] for r in out['records'])} record(s) still hold an old id, "
          f"{out['records_read']} record(s) read; {'nothing left to point' if not left else 'apps still to point'}",
          flush=True)
