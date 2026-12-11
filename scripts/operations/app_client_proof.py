#!/usr/bin/env python3
"""The Rust app client (`lastdb_app_client`) against a real node.

One real daemon with synthetic records. The proof program `lastdb_app_client/examples/live_proof.rs`
uses the generated client for: the API version check, a write, a read by key, a replace with a stale
revision and a create over a record (the conflict code with its reason and index), a read through a
marked field (the client sends it again while the node answers `key_filling`), a key list read page
by page with a cursor, and the changes feed with a delete. Then: the code `schema_absent` for a
schema the node lacks, the schemas action (the declared schema, its fields, owner app and identity
hash), the retry (a spy socket answers `busy` twice, then the node's real version reply; a
`conflict` is not sent again), a list of 150 reads split into calls of 64, 64 and 22, a list of 1100
mutations split into calls of 1024 and 76, a second list that fails in its second part (the first
part stays: a split list is not atomic), and 2124 deletes in three calls. This script reads the
node's own records through the proof harness to check that the client left exactly what it
reported. A second run finds the socket by the discovery rule alone: only `LASTDB_HOME` is set, and
its `owner.sock` leads to the node.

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
    schema = v1.contract.declared_schema(
        "Item", "Hash", {"primary": {"kind": "hash"}, "alternates": {}}, TYPES,
        {name: "App client proof " + name for name in TYPES}, MARKED)
    return v1.reply_body(node.call("/api/apps/declare-schema", {"app_id": APP, "schema": schema}))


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


def register_app(node, root, app, read, write, extensions):
    data = (root.resolve() / "apps" / app / "data").resolve()
    data.mkdir(parents=True, exist_ok=True)
    reply = v1.reply_body(
        node.call(
            "/api/apps/register",
            {"app_api_version": v1.contract.APP_API_VERSION,
                "app": app,
                "access": {"read": read, "write": write, "extensions": extensions},
                "data": str(data),
            },
        )
    )
    require(reply.get("app") == app, f"unexpected app grant reply: {reply!r}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "program", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    (args.output / "node").mkdir(parents=True)
    node = Node(Path(args.daemon), args.revision, args.output / "node")
    try:
        node.start()
        declare(node)
        log = run(args.program, clean_environment(LASTDB_SOCKET_PATH=str(node.socket)), "full")
        checks = log.count("ok: ")
        require(checks >= 24, f"the proof program reported {checks} checks, expected at least 24")
        read = v1.read_items(node, [v1.key_list(SCHEMA)])[0]
        left = sorted(key["hash"] for key in read["keys"])
        require(left == ["a", "b"], f"the node holds {left!r} after the proof, expected ['a', 'b']")
        record = v1.read_items(node, [{"schema": SCHEMA, "key": {"hash": "a"}}])[0]["records"][0]["record"]
        require(record["n"] == 10, f"the replace did not land: {record!r}")
        # Child app_bind while LASTDB_APP=<parent> is set, and the mailbox actions.
        register_app(node, args.output, "clientproof-parent", [SCHEMA], [SCHEMA], ["app_bind", "mailbox"])
        register_app(node, args.output, "clientproof-child", [SCHEMA], [], ["mailbox"])
        app_sock = Path(node.socket).with_name("apps.sock")
        bind_log = run(
            args.program,
            clean_environment(LASTDB_SOCKET_PATH=str(app_sock), LASTDB_APP="clientproof-parent"),
            "child-bind",
        )
        require(bind_log.count("ok: ") == 8, f"child-bind reported {bind_log.count('ok: ')} checks, expected 8")
        # The discovery rule alone: only LASTDB_HOME, whose owner.sock leads to the node.
        home = args.output / "discover"
        home.mkdir()
        (home / "owner.sock").symlink_to(node.socket)
        run(args.program, clean_environment(LASTDB_HOME=str(home)), "discover")
    finally:
        node.close()

    # Second isolated node with an offline local-dev relay target to prove typed
    # the grant action's Idempotency-Key and the publication_status action.
    (args.output / "grants-node").mkdir(parents=True)
    grants_node = Node(
        Path(args.daemon),
        args.revision,
        args.output / "grants-node",
        environment={"LASTDB_DEV_LOCAL_RELAY": "1", "LASTDB_RELAY_URL": "http://127.0.0.1:9"},
    )
    try:
        grants_node.start()
        grants_log = run(
            args.program,
            clean_environment(LASTDB_SOCKET_PATH=str(grants_node.socket)),
            "grants",
        )
        require(grants_log.count("ok: ") == 3, f"grants reported {grants_log.count('ok: ')} checks, expected 3")
    finally:
        grants_node.close()

    append_step_summary(
        "## The Rust app client on a real node\n"
        f"Build under test: `{args.revision}`. `lastdb_app_client` wrote, read, conflicted, read through a marked "
        f"field, paged a key list, followed the changes feed, met the code `schema_absent`, listed the node's schemas, retried, split 150 reads "
        f"and 1100 mutations ({checks} checks passed), bound a child capability socket with `with_app_id`, ran the mailbox actions, "
        "and exercised the grant action's `Idempotency-Key` and the `publication_status` action. A discovery run found the socket "
        "from `LASTDB_HOME` alone.\n")
    print("App client proof passed", flush=True)


if __name__ == "__main__":
    main()
