"""The full comparison and the id map of strict_move.py. Delete with it once no home runs a pre-strict build.

`compare` reads every key of every schema of one database on both nodes and compares, key by key: the record's
fields, its file (bytes compared by SHA-256, read into a scratch folder on each side), its inline file, and its
authors (`created_by`, `updated_by`). A difference is a problem; the caller refuses the copy for it. Authors are
counted, not refused: the new home signs every copied record itself, so `created_by` and `updated_by` name the new
home's node key. With the same `identity.key` (or the same recovery phrase) that is the same key as before, so a
record the owner wrote keeps its authors; a record another key wrote now names the owner, and the old values stay
only in the old home. Nothing lets a caller set them.

The id map is plain JSON of what the two nodes answered: database ids are made by the new node (the Unified id
rule, in Rust); this file only writes down the pairs. Standard library only.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from strict_move_reads import call, catalog, keys_of, selector  # noqa: E402

READ_BATCH = 64
ID_MAP_KIND = "lastdb-home-move-id-map"


def schema_shape(row):
    """What a copied schema must keep: its fields, its primary key, its marked fields, its field types."""
    definition = row.get("definition") or {}
    keys = dict(definition.get("record_keys") or {})
    keys.pop("alternates", None)
    fields = definition.get("fields") or []
    # Listing may still use a fields list, or a fields map after #2591.
    names = sorted(fields if isinstance(fields, dict) else fields)
    if isinstance(fields, dict):
        field_types = {n: fields[n].get("type") for n in fields if "type" in fields[n]} or None
        field_keys = {n: fields[n]["key"] for n in fields if "key" in fields[n]} or None
        schema_type = "HashRange" if (keys.get("primary") or {}).get("kind") == "hash_range" else "Hash"
    else:
        field_types = definition.get("field_types") or None
        field_keys = row.get("field_keys") or None
        schema_type = definition.get("schema_type")
    return {"fields": names, "schema_type": schema_type, "record_keys": keys,
            "field_keys": field_keys, "field_types": field_types}


def read_rows(sock, schema, keys, db, file_dir=None):
    """{key: row} by key, one record per key; with `file_dir` the node places each record's file there."""
    out = {}
    extra = {"file": True, "file_dir": str(file_dir)} if file_dir is not None else {}
    for start in range(0, len(keys), READ_BATCH):
        chunk = keys[start:start + READ_BATCH]
        reads = [{"schema": schema, "key": {"hash": k[0], **({"range": k[1]} if k[1] else {})}, **extra, **selector(db)}
                 for k in chunk]
        for key, result in zip(chunk, call(sock, "/app/read", {"reads": reads})["results"]):
            if "error" in result or len(result.get("records") or []) != 1:
                raise RuntimeError(f"{schema} {key}: expected one record, got {str(result)[:300]}")
            out[key] = result["records"][0]
    return out


def file_digest(row):
    """(size, SHA-256) of the bytes the node placed for this record's file."""
    path = ((row.get("file") or {}).get("path"))
    if not path:
        raise RuntimeError("the node placed no file")
    data = Path(path).read_bytes()
    return len(data), hashlib.sha256(data).hexdigest()


def inline_digest(row):
    inline = row.get("inline_file")
    if not inline:
        return None
    return inline.get("size"), inline.get("sha256"), inline.get("name"), inline.get("media_type"), inline.get("data")


def compare(src, dst, sdb, ddb, label, counts):
    """Compare one database on both nodes. Returns the problems. `counts` gains schemas, records, files and authors."""
    problems = []
    wanted, placed = catalog(src, sdb), catalog(dst, ddb)
    for name in sorted(wanted):
        if name not in placed:
            problems.append(f"{label}{name}: the schema is missing on the new home")
            continue
        if schema_shape(wanted[name]) != schema_shape(placed[name]):
            problems.append(f"{label}{name}: the schema differs on the new home: "
                            f"{schema_shape(wanted[name])} vs {schema_shape(placed[name])}")
            continue
        counts["schemas"] += 1
        keys = keys_of(src, name, sdb)
        if set(keys) != set(keys_of(dst, name, ddb)):
            problems.append(f"{label}{name}: the keys differ")
            continue
        for start in range(0, len(keys), 640):
            part = keys[start:start + 640]
            problems += compare_part(src, dst, sdb, ddb, f"{label}{name}", name, part, counts)
    return problems


def compare_part(src, dst, sdb, ddb, label, schema, keys, counts):
    problems = []
    a, b = read_rows(src, schema, keys, sdb), read_rows(dst, schema, keys, ddb)
    with_file = [k for k in keys if a[k].get("file") or b[k].get("file")]
    files_a, files_b = {}, {}
    if with_file:
        scratch = Path(tempfile.mkdtemp(prefix="lastdb-home-move-compare-"))
        try:
            for side, sock, db, found in (("old", src, sdb, files_a), ("new", dst, ddb, files_b)):
                folder = scratch / side
                folder.mkdir(mode=0o700)
                for key, row in read_rows(sock, schema, with_file, db, folder).items():
                    found[key] = file_digest(row) if row.get("file") else None
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
    for key in keys:
        left, right = a[key], b[key]
        if left.get("record") != right.get("record"):
            problems.append(f"{label} {key}: the record's fields differ")
            continue
        if files_a.get(key) != files_b.get(key):
            problems.append(f"{label} {key}: the file differs: old {files_a.get(key)}, new {files_b.get(key)}")
            continue
        if inline_digest(left) != inline_digest(right):
            problems.append(f"{label} {key}: the inline file differs")
            continue
        counts["records"] += 1
        counts["files"] += 1 if files_a.get(key) else 0
        counts["inline_files"] += 1 if left.get("inline_file") else 0
        old_authors = (left.get("created_by"), left.get("updated_by"))
        new_authors = (right.get("created_by"), right.get("updated_by"))
        if old_authors == new_authors:
            counts["authors_kept"] += 1
        else:
            counts["authors_now_owner"] += 1
            for author in old_authors:
                if author and author not in new_authors:
                    counts["former_authors"].add(author)
    return problems


def new_counts():
    return {"databases": 0, "schemas": 0, "records": 0, "files": 0, "inline_files": 0, "authors_kept": 0,
            "authors_now_owner": 0, "former_authors": set()}


def print_counts(counts, problems):
    former = sorted(counts["former_authors"])
    shown = {k: v for k, v in counts.items() if k != "former_authors"}
    if problems:
        print(f"NOT VERIFIED: {len(problems)} difference(s) between the old home and the new home; do not swap the homes. "
              f"First: {problems[0]}", flush=True)
    else:
        print(f"VERIFIED: every database, schema, record (by key) and file of the old home is in the new home and equal: "
              f"{json.dumps(shown, sort_keys=True)}", flush=True)
    if counts["authors_now_owner"]:
        print(f"AUTHORS: {counts['authors_now_owner']} record(s) were written by another key in the old home and now name "
              f"the new home's own key as created_by/updated_by; the old authors stay in the old home: "
              f"{', '.join(k[:16] for k in former)}", flush=True)
    return {**shown, "former_authors": former}


def write_id_map(path, entries, not_copied, versions):
    """The id map: one entry per database, old id -> new id. Written 0600, replaced whole."""
    body = {"kind": ID_MAP_KIND, "source_api": versions[0], "target_api": versions[1],
            "record_keys": "unchanged: every record keeps its schema name and its key",
            "files": "the same bytes; stored and encrypted again by the new home",
            "databases": entries, "not_copied": not_copied}
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
        json.dump(body, handle, indent=1, sort_keys=True)
    os.replace(temporary, path)
    for entry in entries:
        print(f"ID MAP: {entry['name']} {entry['old_id']} -> {entry['new_id'] or '(not made)'}", flush=True)
    print(f"ID MAP written to {path}", flush=True)
