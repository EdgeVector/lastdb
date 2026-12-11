"""Home copy of an owned database that other nodes follow by its id, on two real nodes with a relay.

The source runs the pinned format-16 build (`previous`), the target the build under test.

A new database gets a new id, so a member of an owned database would lose it. The source holds two owned
databases: one with a grant in force (a member) and one with none. `lastdb home copy` must
copy the one with no member, refuse the one with a member (exit 1, the database named, nothing created for it),
and, with `--accept-new-id`, copy it too, print the new id, and verify equal. Both copies get an id that
differs from the source id. Then `--erase-old-backup` erases the relay copy of the old id of the database with
no member (nothing of it is left on the relay, and it is not uploaded again) and keeps the one with a member.
"""
import argparse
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
from personal_proof_by_id import SYNTHETIC_DEV_ENV_JSON, act, credentials, snapshot_of, uploaded  # noqa: E402
import lastdb_contract  # noqa: E402
import v1_records as v1  # noqa: E402

MEMBER_DB, PLAIN_DB = "with-members", "no-members"
SCHEMA = "memproof/Note"


def place(node, database):
    schema = v1.contract.declared_schema(
        SCHEMA, "Hash", {"primary": {"kind": "hash"}}, dict.fromkeys(("id", "note"), "String"),
        {f: f"members proof {f}" for f in ("id", "note")})
    node.call(f"/api/databases/{database}/apps/declare-schema", {"app_id": "memproof", "schema": schema})
    v1.write_items(node, [v1.create_item(SCHEMA, {"hash": f"k{n}"}, {"id": f"k{n}", "note": database[:8]}, database=database)
                          for n in range(5)])


def run_copy(cli, source, target, extra, files, report, mode="copy"):
    command = [str(cli), "home", mode, "--source-socket", str(source.socket), "--target-socket", str(target.socket),
               "--files-dir", str(files), *(["--report", str(report)] if mode == "copy" else []), *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=900)
    print(done.stdout, done.stderr, flush=True)
    return done


def relay_bytes(relay, database):
    """(files, bytes) the relay holds of one database in its logs, blobs and staging. (0, 0) when it holds nothing."""
    files = [f for kind in ("logs", "blobs", "staging") for f in (relay.data / kind / database).rglob("*") if f.is_file()]
    return len(files), sum(f.stat().st_size for f in files)


def rows(node):
    return {d["name"]: d for d in node.call("/api/databases")[0]["databases"] if not d.get("default")}


def prove(args, previous):
    out = args.output
    root = out / "relay-members"
    root.mkdir()
    relay = Relay(Path(args.relay_bin), root)
    source = argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]),
                                revision=previous["source_git_oid"], version_marker=previous["version"])
    a = Device("members-src", source, out, relay)
    a.node.environment["LASTDB_DEV_ENVIRONMENTS_JSON"] = SYNTHETIC_DEV_ENV_JSON
    (out / "members-dst").mkdir()
    target = Node(Path(args.daemon), args.revision, out / "members-dst")
    work = Path(tempfile.mkdtemp(prefix="home-copy-members-"))
    try:
        relay.start()
        a.init()
        a.start()
        # The format-16 build registers an app without an app API version.
        credentials(a, app_api_version=None)
        ids = {}
        for name in (MEMBER_DB, PLAIN_DB):
            ids[name] = a.node.call("/api/databases", {"name": name})[0]["database"]["id"]
            place(a.node, ids[name])
            wait(f"the spool of {name} to be acknowledged", uploaded(a, ids[name]))
            snapshot_of(a, ids[name])
        act(a, action="grant", database=ids[MEMBER_DB], grantee=secrets.token_hex(32), role="read",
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
        for name in (MEMBER_DB, PLAIN_DB):
            require(relay_bytes(relay, ids[name])[0] > 0, f"{name}: the relay holds nothing of it before the erase")
        erase = run_copy(args.cli, a.node, target, ["--accept-new-id", "--erase-old-backup"], work / "files", work / "erase.json")
        require(erase.returncode == 0, f"--erase-old-backup exit {erase.returncode}")
        require(f"ERASED: the old cloud copy of database {PLAIN_DB}" in erase.stdout, "the plain database was not reported erased")
        require(f"KEPT: the old cloud copy of database {MEMBER_DB}" in erase.stdout, "the database with a member was not reported kept")
        done = lastdb_contract.validate("HomeCopyReportJson", json.loads((work / "erase.json").read_text()))
        require([d["id"] for d in done["erased_old_databases"]] == [ids[PLAIN_DB]]
                and [d["id"] for d in done["kept_old_databases"]] == [ids[MEMBER_DB]], f"report: {done!r}")
        # The source node must not upload the erased database again, so wait for some sync turns.
        time.sleep(20)
        require(relay_bytes(relay, ids[PLAIN_DB]) == (0, 0), f"the old copy is still on the relay: {relay_bytes(relay, ids[PLAIN_DB])}")
        require(relay_bytes(relay, ids[MEMBER_DB])[0] > 0, "the old copy of the database with a member was erased")
        again = run_copy(args.cli, a.node, target, ["--erase-old-backup"], work / "files", None, mode="verify")
        require(again.returncode != 0, "--erase-old-backup was accepted outside copy")
        return (f"Owned database with a member: refused without --accept-new-id; copied with it under a new id "
                f"({ids[MEMBER_DB][:12]} -> {held[MEMBER_DB]['id'][:12]}); a database with no member copied unflagged, new id too. "
                f"`--erase-old-backup` left nothing of the old id of the database with no member on the relay (0 files, 0 bytes, "
                f"still 0 after 20 s) and kept the old copy of the one with a member.")
    finally:
        try:
            target.close()
        finally:
            cleanup_owned((a,), (relay,))
