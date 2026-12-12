#!/usr/bin/env python3
"""Every request body `lastdb home` (scripts/home/copy.py) sends is a value of its route's contract type.

copy.py is embedded in the CLI and stays standard library only, so it cannot import the contract
module. Its request builders are checked here instead, with sample values, against the generated
contract (`scripts/lib/lastdb_contract.py`), and its batch sizes against the contract's list limits.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "lib"))
import lastdb_contract  # noqa: E402

# copy.py imports reads from its own directory. Loading the file by path does not put that directory on sys.path.
sys.path.insert(0, str(ROOT / "scripts" / "home"))
SPEC = importlib.util.spec_from_file_location("home_copy", ROOT / "scripts" / "home" / "copy.py")
copy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(copy)

SCHEMA = "app/Item"
DATABASE = "work"
KEY = ("h", "r")


def main() -> int:
    definition = lastdb_contract.declared_schema(
        SCHEMA, "Hash", {"primary": {"kind": "hash"}}, {"id": "String"})
    file = {"name": "a.txt", "media_type": "text/plain", "path": "/tmp/a.txt"}
    inline = {"path": "/tmp/inline-0.bin", "name": "a.txt"}
    bodies = [
        ("read", copy.keys_read(SCHEMA)),
        ("read", copy.keys_read(SCHEMA, DATABASE, "cursor")),
        ("read", copy.records_read(SCHEMA, [KEY, ("h", None)], DATABASE)),
        ("read", copy.records_read(SCHEMA, [KEY], None, "/tmp/files")),
        ("write", {"mutations": [copy.create_item(SCHEMA, KEY, {"id": "h"}, DATABASE, file, inline)]}),
        ("write", {"mutations": [copy.create_item(SCHEMA, ("h", None), {"id": "h"})]}),
        ("appsDeclareSchema", copy.REQUESTS["appsDeclareSchema"](SCHEMA, definition)),
        ("databases", copy.REQUESTS["databases"]("a" * 64)),
        ("databasesCreate", copy.REQUESTS["databasesCreate"](DATABASE)),
        ("backupSnapshotRequest", copy.REQUESTS["backupSnapshotRequest"]("a" * 64)),
    ]
    failures = []
    for operation_id, body in bodies:
        try:
            lastdb_contract.check_request(operation_id, body)
        except lastdb_contract.ContractError as error:
            failures.append(f"{operation_id}: {error}")
    if copy.READ_BATCH != lastdb_contract.limit("ReadRequest", "reads", "maxItems"):
        failures.append("READ_BATCH is not the contract's reads per request")
    if copy.WRITE_BATCH > lastdb_contract.limit("WriteRequest", "mutations", "maxItems"):
        failures.append("WRITE_BATCH is over the contract's mutations per request")
    for failure in failures:
        print(f"scripts/home/copy.py: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
