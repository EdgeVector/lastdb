#!/usr/bin/env python3
"""The Rust app client (`lastdb_app_client`) against a real node.

One real daemon with synthetic records. The proof program `lastdb_app_client/examples/live_proof.rs`
uses the crate for: the API version check, a write, a read by key, a replace with a stale revision
(a typed conflict), a create over a record (a typed conflict), a read through a marked field
(inside `retry_key_filling`), a key list read page by page with a cursor, a refused list of 65
reads, and the changes feed with a delete. Then this script reads the node's own records through
the proof harness to check that the crate left exactly what it reported. A second run finds the
socket by the discovery rule alone: only `LASTDB_HOME` is set, and its `folddb.sock` leads to the node.

Real processes only. No switch of the daemon is set for this proof.
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import require  # noqa: E402
import v1_records as v1  # noqa: E402

APP = "clientproof"
SCHEMA = f"{APP}/Item"
TYPES = {"id": "String", "state": "String", "n": "Integer"}
MARKED = {"state": {"alternate_key": True}}


def declare(node):
    """Declare by the app route, as the installer does. `state` is a marked field."""
    sys.path.insert(0, str(_OPS.parent / "release"))
    from stable_place import expand_manifest_schema
    fields = {name: {"type": kind, "description": "App client proof " + name} for name, kind in TYPES.items()}
    for name, mark in MARKED.items():
        fields[name] = fields[name] | mark
    body = {"name": "Item", "schema_type": "Hash", "fields": fields,
            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}}}
    return v1.reply_body(node.call("/api/apps/declare-schema", {"app_id": APP, "schema": expand_manifest_schema(body)}))


def run(program, environment, mode):
    """Run the proof program. Its output is the proof log."""
    result = subprocess.run([str(program), mode], env=environment, capture_output=True, text=True,
                            timeout=300, check=False)
    print(result.stdout, end="", flush=True)
    print(result.stderr, end="", file=sys.stderr, flush=True)
    require(result.returncode == 0, f"live_proof {mode} exited {result.returncode}")
    return result.stdout


def clean_environment(**extra):
    kept = {k: v for k, v in os.environ.items() if not k.startswith(("LASTDB", "FOLDDB"))}
    return kept | extra


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "program", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    (args.output / "node").mkdir(parents=True)
    node = Node(Path(args.daemon), args.revision, args.output / "node", environment={"EXEMEM_API_URL": "http://127.0.0.1:9"})
    try:
        node.start()
        declare(node)
        log = run(args.program, clean_environment(LASTDB_SOCKET_PATH=str(node.socket)), "full")
        checks = log.count("ok: ")
        require(checks >= 11, f"the proof program reported {checks} checks, expected at least 11")
        read = v1.read_items(node, [v1.key_list(SCHEMA)])[0]
        left = sorted(key["hash"] for key in read["keys"])
        require(left == ["a", "b"], f"the node holds {left!r} after the proof, expected ['a', 'b']")
        record = v1.read_items(node, [{"schema": SCHEMA, "key": {"hash": "a"}}])[0]["records"][0]["record"]
        require(record["n"] == 10, f"the replace did not land: {record!r}")
        # The discovery rule alone: only LASTDB_HOME, whose folddb.sock leads to the node.
        home = args.output / "discover"
        home.mkdir()
        (home / "folddb.sock").symlink_to(node.socket)
        run(args.program, clean_environment(LASTDB_HOME=str(home)), "discover")
    finally:
        node.close()
    append_step_summary(
        "## The Rust app client on a real node\n"
        f"Build under test: `{args.revision}`. `lastdb_app_client` wrote, read, conflicted, read through a marked "
        f"field, paged a key list and followed the changes feed ({checks} checks passed); the node held exactly "
        "the records it reported. A second run found the socket from `LASTDB_HOME` alone.\n")
    print("App client proof passed", flush=True)


if __name__ == "__main__":
    main()
