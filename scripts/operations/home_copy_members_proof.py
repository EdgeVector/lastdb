"""Home copy of an owned database that other nodes follow by its id, on two real nodes with a relay.

A new database gets a new id, so a member of an owned database would lose it. The source holds two owned
databases: one with a grant in force (a member) and one with none. `lastdb home copy` must
copy the one with no member, refuse the one with a member (exit 1, the database named, nothing created for it),
and, with `--accept-new-id`, copy it too, print the new id, and verify equal. Both copies get an id that
differs from the source id.
"""
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from benchmarks.node import Node  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import Device, Relay, require, wait  # noqa: E402
from member_node import act, register, uploaded  # noqa: E402
import lastdb_contract  # noqa: E402
import v1_records as v1  # noqa: E402

MEMBER_DB, PLAIN_DB = "with-members", "no-members"
SCHEMA = "memproof/Note"


def place(node, database):
    schema = v1.contract.declared_schema(
        SCHEMA, {"primary": {"kind": "hash"}}, dict.fromkeys(("id", "note"), "string"),
        {f: f"members proof {f}" for f in ("id", "note")})
    node.call("/api/apps/declare-schema", {"database": database, "app_id": "memproof", "schema": schema})
    v1.write_items(node, [v1.create_item(SCHEMA, {"hash": f"k{n}"}, {"id": f"k{n}", "note": database[:8]}, database=database)
                          for n in range(5)])


def run_copy(cli, source, target, extra, files, report, mode="copy"):
    command = [str(cli), "home", mode, "--source-socket", str(source.socket), "--target-socket", str(target.socket),
               "--files-dir", str(files), *(["--report", str(report)] if mode == "copy" else []), *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=900)
    print(done.stdout, done.stderr, flush=True)
    return done


def rows(node):
    return {d["name"]: d for d in node.call("/api/databases")[0]["databases"] if not d.get("default")}


def prove(args):
    out = args.output
    root = out / "relay-members"
    root.mkdir()
    relay = Relay(Path(args.relay_bin), root)
    a = Device("members-src", args, out, relay)
    (out / "members-dst").mkdir()
    target = Node(Path(args.daemon), args.revision, out / "members-dst")
    work = Path(tempfile.mkdtemp(prefix="home-copy-members-"))
    try:
        relay.start()
        a.init()
        a.start()
        register(a.node, [SCHEMA])
        ids = {}
        for name in (MEMBER_DB, PLAIN_DB):
            ids[name] = a.node.call("/api/databases", {"name": name})[0]["database"]["id"]
            place(a.node, ids[name])
            wait(f"the spool of {name} to be acknowledged", lambda name=name: uploaded(a.node, ids[name]))
        act(a.node, action="grant", database=ids[MEMBER_DB], grantee=secrets.token_hex(32), role="read",
            until_ms=int(time.time() * 1000) + 3_600_000)
        target.start()
        refused = run_copy(args.cli, a.node, target, [], work / "files", work / "refused.json")
        require(refused.returncode == 1 and f"FAILED database {MEMBER_DB}" in refused.stdout and "has members" in refused.stdout,
                f"a database with a member was not refused: exit {refused.returncode}")
        held = rows(target)
        require(PLAIN_DB in held and MEMBER_DB not in held, f"the target holds {sorted(held)} after the refused copy")
        accepted = run_copy(args.cli, a.node, target, ["--accept-new-id"], work / "files", work / "accepted.json")
        require(accepted.returncode == 0 and "NEW ID:" in accepted.stdout, f"--accept-new-id exit {accepted.returncode}")
        report = lastdb_contract.validate(
            "HomeCopyReportJson", json.loads((work / "accepted.json").read_text()))["database_ids"]
        held = rows(target)
        for name in (MEMBER_DB, PLAIN_DB):
            require(held[name]["id"] == report[name]["target"] != ids[name] == report[name]["source"],
                    f"{name}: ids source {ids[name]} target {held[name]['id']}")
        require(len(report[MEMBER_DB]["members"]) == 1 and report[PLAIN_DB]["members"] == [], f"members: {report!r}")
        verify = run_copy(args.cli, a.node, target, [], work / "files", None, mode="verify")
        require(verify.returncode == 0, f"verify exit {verify.returncode}: {verify.stdout[-300:]}")
        return (f"Owned database with a member: refused without --accept-new-id; copied with it under a new id "
                f"({ids[MEMBER_DB][:12]} -> {held[MEMBER_DB]['id'][:12]}); a database with no member copied unflagged, new id too.")
    finally:
        try:
            target.close()
        finally:
            cleanup_owned((a,), (relay,))
