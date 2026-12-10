#!/usr/bin/env python3
"""Copy a LastDB home into a new home across a home format change: read one running node, write another.

`lastdb home` runs this program from inside the signed CLI (docs/home-format-change.md).
`precheck` (source only) counts records with a file or an inline file. `plan` counts. `copy` declares
each schema of the source on the target, then copies every record (keys listed, reads of 64, creates in
batches), every file, and every inline file whose read returns bytes. `verify` compares both nodes.
Only the default database is copied. The source is never written. Both nodes are named by their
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


def call(sock, path, body=None):
    payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
    connection = UnixConnection(sock, timeout=300)
    try:
        connection.request("GET" if body is None else "POST", path, payload,
                           {"Content-Type": "application/json", "X-LastDB-Client": "home-copy"})
        response = connection.getresponse()
        status, raw = response.status, response.read()
    finally:
        connection.close()
    if status != 200:
        raise RuntimeError(f"{path}: HTTP {status}: {raw[:400]!r}")
    reply = json.loads(raw)
    return reply.get("data", reply) if isinstance(reply, dict) else reply


def catalog(sock):
    rows = call(sock, SCHEMAS)["schemas"]
    return {row["name"]: row for row in rows if row.get("definition")}


def keys_of(sock, schema):
    found, cursor = [], None
    while True:
        read = {"schema": schema, "keys_only": True, "limit": 1000}
        if cursor:
            read["cursor"] = cursor
        page = call(sock, "/v1/read", {"reads": [read]})["results"][0]
        if "error" in page:
            raise RuntimeError(f"{schema}: {page['error']}")
        found.extend((k["hash"], k.get("range")) for k in page["keys"])
        cursor = page.get("next_cursor")
        if not cursor:
            return found


def key_input(key):
    return {"hash": key[0], **({"range": key[1]} if key[1] else {})}


def read_records(sock, schema, keys, files=None):
    """{key: (record, file_info, inline)} for `keys`; a file is written to `files` first."""
    out = {}
    for start in range(0, len(keys), READ_BATCH):
        chunk = keys[start:start + READ_BATCH]
        results = call(sock, "/v1/read", {"reads": [{"schema": schema, "key": key_input(k)} for k in chunk]})["results"]
        for key, result in zip(chunk, results):
            if "error" in result or len(result["records"]) != 1:
                raise RuntimeError(f"{schema} {key}: {result}")
            row = result["records"][0]
            info = None
            if row.get("file"):
                if files is None:
                    info = {"name": row["file"].get("name"), "media_type": row["file"].get("media_type"), "path": None}
                else:
                    again = call(sock, "/v1/read", {"reads": [{"schema": schema, "key": key_input(key), "file": True,
                                                              "file_dir": str(files)}]})["results"][0]["records"][0]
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


def write_all(sock, schema, rows):
    batch, size = [], 0
    with tempfile.TemporaryDirectory(prefix="lastdb-home-copy-inline-") as stage:
        stage_dir = Path(stage)
        for index, (key, (record, info, inline)) in enumerate(rows.items()):
            item = {"schema": schema, "op": "create", "key": key_input(key), "record": record}
            if info:
                item["file"] = {k: v for k, v in info.items() if v}
            if inline and "data" in inline:
                item["inline_file"] = stage_inline(stage_dir, index, inline, schema, key)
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


def precheck(src):
    """Read-only: count the records that hold a file or an inline file, schema by schema."""
    total = {"records": 0, "files": 0, "inline_files": 0, "inline_files_without_data": 0}
    for name in sorted(catalog(src)):
        keys = keys_of(src, name)
        found = {"files": 0, "inline_files": 0, "without_data": 0}
        for start in range(0, len(keys), 640):
            for _, info, inline in read_records(src, name, keys[start:start + 640]).values():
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


def run(args):
    if args.mode == "precheck":
        return precheck(args.source_socket)
    started = time.monotonic()
    src, dst = args.source_socket, args.target_socket
    versions = [call(s, "/api/version") for s in (src, dst)]
    report = {"source_api": versions[0]["api_version"], "target_api": versions[1]["api_version"], "schemas": {}}
    databases = call(src, "/api/databases").get("databases", [])
    extra = [d["id"] for d in databases if not d.get("default")]
    report["other_databases"] = extra
    if extra:
        print(f"WARNING: the source holds other databases, which this script does not copy: {extra}", flush=True)
    wanted = catalog(src)
    if args.mode == "copy":
        for name, row in wanted.items():
            call(dst, "/api/apps/declare-schema", {"app_id": name.split("/")[0], "schema": row["definition"]})
    if args.mode != "plan":
        placed = catalog(dst)
        for name, row in wanted.items():
            there = placed.get(name, {})
            if there.get("field_keys") != row.get("field_keys"):
                raise RuntimeError(f"{name}: the target holds other marked fields")
    files = Path(args.files_dir) if args.files_dir else None
    if files:
        files.mkdir(mode=0o700, parents=True, exist_ok=True)
    problems, moved = [], 0
    for name in sorted(wanted):
        keys = keys_of(src, name)
        have = set(keys_of(dst, name)) if args.mode != "plan" else set()
        entry = report["schemas"][name] = {"source": len(keys), "target": len(have)}
        if args.mode == "plan":
            continue
        if args.mode == "copy":
            todo = [k for k in keys if k not in have]
            for start in range(0, len(todo), 640):
                rows = read_records(src, name, todo[start:start + 640], files)
                if any(inline and "data" not in inline for _, _, inline in rows.values()) and not args.skip_inline:
                    raise RuntimeError(f"{name}: records hold an inline file; the source read gave no bytes")
                write_all(dst, name, rows)
                moved += len(rows)
            entry["copied"] = len(todo)
        have = set(keys_of(dst, name))
        if have != set(keys):
            problems.append(f"{name}: keys differ (source {len(keys)}, target {len(have)})")
            continue
        if args.mode == "verify":
            for start in range(0, len(keys), 640):
                part = keys[start:start + 640]
                a, b = read_records(src, name, part), read_records(dst, name, part)
                for key in part:
                    if (a[key][0] != b[key][0] or bool(a[key][1]) != bool(b[key][1])
                            or not inline_matches(a[key][2], b[key][2])):
                        problems.append(f"{name} {key}: record differs")
    report.update(records_total=sum(s["source"] for s in report["schemas"].values()), records_copied=moved,
                  seconds=round(time.monotonic() - started, 2), problems=problems)
    if moved:
        report["records_per_second"] = round(moved / max(report["seconds"], 0.001), 1)
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=1, sort_keys=True))
    print(json.dumps({k: v for k, v in report.items() if k != "schemas"}, sort_keys=True), flush=True)
    return 1 if problems else 0


def main():
    parser = argparse.ArgumentParser(prog="lastdb home", description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["precheck", "plan", "copy", "verify"])
    parser.add_argument("--source-socket", required=True)
    parser.add_argument("--target-socket", default="")
    parser.add_argument("--files-dir", help="where file bytes are placed (copy needs it); keep it while records name them")
    parser.add_argument("--skip-inline", action="store_true")
    parser.add_argument("--report")
    args = parser.parse_args()
    if args.mode != "precheck" and (not args.target_socket or os.path.realpath(args.source_socket) == os.path.realpath(args.target_socket)):
        sys.exit("name a target socket other than the source")
    if args.mode == "copy" and not args.files_dir:
        sys.exit("copy needs --files-dir: a lasting folder for the bytes of records' files")
    sys.exit(run(args))


if __name__ == "__main__":
    main()
