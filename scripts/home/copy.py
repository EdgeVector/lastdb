#!/usr/bin/env python3
"""Copy a LastDB home into a new home across a home format change: read one running node, write another.

`lastdb home` runs this program from inside the signed CLI (docs/home-format-change.md).
`precheck` (source only) counts records with a file or an inline file. `plan` counts. `copy` declares
each schema of the source on the target, then copies every record (keys listed, reads of 64, creates in
batches), every file, and every inline file whose read returns bytes. `verify` compares both nodes.
Every database this home owns is copied: the default one, and each other owned database, which is created
on the target under the same name and gets the same schemas and records. A database joined from a
publisher (its row names a publisher) keeps its data with that publisher: it is listed with the command
that joins it again, never copied. A new database gets a new id (an id cannot be chosen), so an owned
database that has members (a grant in force, or public read) is refused unless `--accept-new-id` is
set: its members follow it by id and would lose it. If any owned database fails, the program names it and exits 1.
With `--erase-old-backup` (copy only), once every database is copied and compared record by record, the source node
erases the LastDB Cloud copy of each other owned database under its old id and stops syncing it. A database with
members is kept (they read that copy) and named. The default database keeps its id: erase its old copy with
`lastdb backup snapshot --erase-old-backup` on the new home.
The source is never written. Both nodes are named by their
owner sockets and each runs its own build, so no build reads another format. Records whose inline file
carries no `data` (older source builds) are refused unless `--skip-inline` is set.
Standard library only: the CLI embeds this file.
"""
import argparse
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time

READ_BATCH = 64
KEYS_PAGE = 1000
WRITE_BATCH = 100
WRITE_BYTES = 2_000_000
SCHEMAS = "/api/schemas?include_full=true&include_definitions=true&include_definition_ids=true"


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.socket_path))


def call(sock, path, body=None, headers=None):
    payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
    connection = UnixConnection(sock, timeout=300)
    try:
        connection.request("GET" if body is None else "POST", path, payload,
                           {"Content-Type": "application/json", "X-LastDB-Client": "home-copy", **(headers or {})})
        response = connection.getresponse()
        status, raw = response.status, response.read()
    finally:
        connection.close()
    if status != 200:
        raise RuntimeError(f"{path}: HTTP {status}: {raw[:400]!r}")
    return json.loads(raw)


# The request bodies this program sends. scripts/lints/home_copy_contract.py checks each one
# against the contract in CI; this file stays standard library only.
def selector(db):
    """The `database` member of a read or a write item. The default database names none."""
    return {"database": db} if db else {}


def keys_read(schema, db=None, cursor=None):
    """A `/v1/read` request for one page of a schema's primary keys."""
    return {"reads": [{"schema": schema, "keys_only": True, "limit": KEYS_PAGE, **selector(db),
                       **({"cursor": cursor} if cursor else {})}]}


def records_read(schema, keys, db=None, file_dir=None):
    """A `/v1/read` request for `keys` by key; with `file_dir` the node places each file there."""
    extra = {"file": True, "file_dir": str(file_dir)} if file_dir is not None else {}
    return {"reads": [{"schema": schema, "key": key_input(k), **extra, **selector(db)} for k in keys]}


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


def create_item(schema, key, record, db=None, file=None, inline_file=None):
    """One create mutation of a `/v1/write` request."""
    return {"schema": schema, "op": "create", "key": key_input(key), "record": record, **selector(db),
            **({"file": file} if file else {}), **({"inline_file": inline_file} if inline_file else {})}


REQUESTS = {  # operation id -> builder of its request body
    "appsDeclareSchema": lambda name, definition: {"app_id": name.split("/")[0], "schema": definition},
    "databases": lambda database_id: {"action": "grants", "database": database_id},
    "databasesCreate": lambda name: {"name": name},
    "backupSnapshotRequest": lambda database_id: {"database": database_id, "erase_relay_copy": True},
}


def key_input(key):
    return {"hash": key[0], **({"range": key[1]} if key[1] else {})}


def read_records(sock, schema, keys, files=None, db=None):
    """{key: (record, file_info, inline)} for `keys`; a file is written to `files` first."""
    out = {}
    for start in range(0, len(keys), READ_BATCH):
        chunk = keys[start:start + READ_BATCH]
        results = call(sock, "/v1/read", records_read(schema, chunk, db))["results"]
        for key, result in zip(chunk, results):
            if "error" in result or len(result["records"]) != 1:
                raise RuntimeError(f"{schema} {key}: {result}")
            row = result["records"][0]
            info = None
            if row.get("file"):
                if files is None:
                    info = {"name": row["file"].get("name"), "media_type": row["file"].get("media_type"), "path": None}
                else:
                    again = call(sock, "/v1/read", records_read(schema, [key], db, files))["results"][0]["records"][0]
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
            item = create_item(schema, key, record, db, file, link)
            cost = len(json.dumps(item))
            if batch and (len(batch) >= WRITE_BATCH or size + cost > WRITE_BYTES):
                call(sock, "/v1/write", {"mutations": batch})
                batch, size = [], 0
            batch.append(item)
            size += cost
        if batch:
            call(sock, "/v1/write", {"mutations": batch})


def inline_matches(a, b):
    if (a is None) != (b is None):
        return False
    if a is None:
        return True
    keys = ("name", "media_type", "size", "sha256")
    if any(a.get(k) != b.get(k) for k in keys):
        return False
    return ("data" not in a) or ("data" not in b) or (a["data"] == b["data"])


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
    """Who follows an owned database by its id: the keys with a grant in force, and 'any' for public read."""
    try:
        reply = call(sock, "/v1/x/databases", REQUESTS["databases"](row["id"]))
    except RuntimeError as error:
        if "no_cloud_account" in str(error):  # a node with no cloud account cannot share: nobody follows its databases
            return []
        raise
    found = [m["nodeKey"] for m in reply.get("members") or []]
    return found + (["any"] if reply.get("any") else [])


def target_database(dst, row, mode):
    """The id of the owned database on the target that matches the source row by name; `copy` creates it."""
    for there in database_rows(dst):
        if there.get("name") == row.get("name") and not there.get("default") and not there.get("publisher"):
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
            path = "/api/apps/declare-schema" if ddb is None else f"/api/databases/{ddb}/apps/declare-schema"
            call(dst, path, REQUESTS["appsDeclareSchema"](name, row["definition"]))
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
        if have != set(keys):
            problems.append(f"{label}{name}: keys differ (source {len(keys)}, target {len(have)})")
            continue
        if args.mode == "verify":
            for start in range(0, len(keys), 640):
                part = keys[start:start + 640]
                a, b = read_records(src, name, part, db=sdb), read_records(dst, name, part, db=ddb)
                for key in part:
                    if (a[key][0] != b[key][0] or bool(a[key][1]) != bool(b[key][1])
                            or not inline_matches(a[key][2], b[key][2])):
                        problems.append(f"{label}{name} {key}: record differs")
    return moved, problems


def erase_old_copies(args, src, dst, units, report):
    """After the copy: verify every database record by record, then have the source node erase the relay copy of each
    other owned database under its old id. Members keep their copy. Returns the problems."""
    check = argparse.Namespace(**{**vars(args), "mode": "verify"})
    problems = []
    for label, sdb, ddb, name in units:
        problems += copy_database(check, src, dst, sdb, ddb, label, None, {"schemas": {}})[1]
    if problems:
        print("NOT ERASED: the copy did not verify, so no old backup was erased", flush=True)
        return problems
    report["erased_old_databases"], report["kept_old_databases"] = [], []
    for name, ids in report["database_ids"].items():
        if ids["members"]:
            report["kept_old_databases"].append({"name": name, "id": ids["source"], "reason": "members"})
            print(f"KEPT: the old cloud copy of database {name} ({ids['source']}) stays, because its members still read it", flush=True)
            continue
        try:
            call(src, "/api/backup/snapshot", REQUESTS["backupSnapshotRequest"](ids["source"]))
            report["erased_old_databases"].append({"name": name, "id": ids["source"]})
            print(f"ERASED: the old cloud copy of database {name} ({ids['source']})", flush=True)
        except RuntimeError as error:
            text = str(error)
            if "no relay is configured" in text:
                print(f"NOTHING TO ERASE: database {name} has no cloud copy", flush=True)
            elif "unknown field" in text:
                problems.append(f"{name}: the source node is too old to erase a cloud copy; run the source on a build that does, then erase by hand")
            else:
                problems.append(f"{name}: the old cloud copy was not erased: {text}")
    return problems


def run(args):
    if args.mode == "precheck":
        return precheck(args.source_socket)
    started = time.monotonic()
    src, dst = args.source_socket, args.target_socket
    versions = [call(s, "/api/version") for s in (src, dst)]
    report = {"source_api": versions[0]["api_version"], "target_api": versions[1]["api_version"], "schemas": {}}
    _, owned, joined = split_databases(src)
    report["databases"] = ["(default)"] + [d.get("name") or d["id"] for d in owned]
    report["joined_databases"] = [{"id": d["id"], "name": d.get("name"), "publisher": d["publisher"],
                                   "rejoin": f"lastdb share accept --link <link from the publisher> --name {d.get('name') or d['id']}"}
                                  for d in joined]
    for d in report["joined_databases"]:
        print(f"NOT COPIED: database {d['name'] or d['id']} is joined from {d['publisher']}; its data stays with the publisher. "
              f"Ask them for a new link, then run: {d['rejoin']}", flush=True)
    files = Path(args.files_dir) if args.files_dir else None
    if files:
        files.mkdir(mode=0o700, parents=True, exist_ok=True)
    problems, moved, failed = [], 0, []
    units = [("", None, None, "(default)")]
    report["database_ids"] = {}
    for row in owned:
        name = row.get("name") or row["id"]
        try:
            followers = members_of(src, row) if args.mode != "verify" else []
            if followers and not args.accept_new_id:
                raise RuntimeError(f"it has members ({len(followers)}: {', '.join(k[:12] for k in followers)}) and the copy gets a new "
                                   "database id, so they would lose it. Nothing was copied for it. To copy it anyway and give them "
                                   "the new database, run again with --accept-new-id and follow docs/home-format-change.md#databases-you-shared")
            ddb = target_database(dst, row, args.mode)
            units.append((f"[{name}] ", row["id"], ddb, name))
            report["database_ids"][name] = {"source": row["id"], "target": ddb, "members": followers}
            if followers and ddb:
                print(f"NEW ID: database {name} has {len(followers)} member(s). Old id {row['id']}, new id {ddb}. After the swap, "
                      f"grant each member again on the new database and send a new link: lastdb share link --database {name}", flush=True)
        except Exception as error:  # a failed create is reported with the database's name
            failed.append(f"{name}: {error}")
            print(f"FAILED database {name}: {error}", flush=True)
    for label, sdb, ddb, name in units:
        if sdb and ddb is None and args.mode != "plan":
            failed.append(f"{name}: the target holds no database with this name")
            print(f"FAILED database {name}: the target holds no database with this name", flush=True)
            continue
        try:
            did, bad = copy_database(args, src, dst, sdb, ddb, label, files, report)
            moved += did
            problems += bad
        except Exception as error:  # one database fails alone; the rest still run, the exit code is 1
            failed.append(f"{name}: {error}")
            print(f"FAILED database {name}: {error}", flush=True)
    problems += [f"database {f}" for f in failed]
    if args.erase_old_backup and not problems:
        problems += erase_old_copies(args, src, dst, units, report)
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
    parser = argparse.ArgumentParser(prog="lastdb home", description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["precheck", "plan", "copy", "verify"])
    parser.add_argument("--source-socket", required=True)
    parser.add_argument("--target-socket", default="")
    parser.add_argument("--files-dir", help="where file bytes are placed (copy needs it); keep it while records name them")
    parser.add_argument("--skip-inline", action="store_true")
    parser.add_argument("--accept-new-id", action="store_true",
                        help="copy owned databases that have members, which get a new id (members must be given the new database)")
    parser.add_argument("--erase-old-backup", action="store_true",
                        help="copy only: after the copy verifies, erase the old cloud copy of each other owned database (not one with members)")
    parser.add_argument("--report")
    args = parser.parse_args()
    if args.mode != "precheck" and (not args.target_socket or os.path.realpath(args.source_socket) == os.path.realpath(args.target_socket)):
        sys.exit("name a target socket other than the source")
    if args.erase_old_backup and args.mode != "copy":
        sys.exit("--erase-old-backup applies to copy")
    if args.mode == "copy" and not args.files_dir:
        sys.exit("copy needs --files-dir: a lasting folder for the bytes of records' files")
    sys.exit(run(args))


if __name__ == "__main__":
    main()
