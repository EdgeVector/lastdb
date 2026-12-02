#!/usr/bin/env python3
"""The one-time relay clear of a moved home, proved end to end on the Exemem DEV relay.

Run by hand on a macOS arm64 machine with DEV AWS access, on scratch homes only. It never touches a
primary home and never PROD. Steps (each prints one line, no key, no phrase):

 1. The owner's build (the published nightly of `home_copy_proof.py`, home format 15) makes a home, registers a
    throwaway DEV account (`backup connect --env dev`), writes synthetic records and publishes a snapshot to the
    DEV relay.
 2. The data is copied to a new home with the same identity key (`home_copy.py`) and the build under test (format
    16) starts on it with the same account against the DEV relay: it is refused its first snapshot. A second,
    made-here database of the same account is created on the new home and synced.
 3. The new node stops. The clear command of EdgeVector/exemem-infra (`--clear-script`) runs a dry run, a run
    with a wrong expected count (it must refuse and change nothing), `--apply`, and `--apply` again (nothing to
    do). The other database and the account rows are read before and after.
 4. The new node starts again and publishes its first snapshot; `lastdb status` shows cloud sync healthy.
 5. A third home is restored from the recovery phrase alone and equals the new home (`home_copy.py verify`).
 6. The made-here database still reads and syncs. The account rows are as they were.
 7. Cleanup: every database of the throwaway account is cleared with the same command and the billing counter
    of the account must be exactly 0 (the release is exact).
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release")]
from home_copy_proof import TAG, copy, seed  # noqa: E402
from personal_proof_by_id import SHARED, uploaded, write_in  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import FIELDS, Device, DeployedRelay, create, require, wait  # noqa: E402
from record_runs import definition, system_seed  # noqa: E402
import upgrade_proof  # noqa: E402

REFUSAL = "cannot publish an initial snapshot: the relay already holds device streams"
DEV = {"region": "us-west-2", "stack": "ExememStack-dev", "auth": "ExememAuth-dev", "billing": "ExememBilling-dev"}


def aws(*arguments, region=DEV["region"]):
    done = subprocess.run(["aws", *arguments, "--region", region, "--output", "json"], capture_output=True, text=True,
                          timeout=120, check=False)
    require(done.returncode == 0, f"aws {' '.join(arguments[:2])} failed: {done.stderr[-300:]}")
    return json.loads(done.stdout) if done.stdout.strip() else None


def relay_origin():
    outputs = aws("cloudformation", "describe-stacks", "--stack-name", DEV["stack"])["Stacks"][0]["Outputs"]
    url = next(o["OutputValue"] for o in outputs if o["OutputKey"] == "HttpApiUrl").rstrip("/")
    return url[:-len("/relay/v1")] if url.endswith("/relay/v1") else url


def row(table, account):
    item = aws("dynamodb", "get-item", "--table-name", table, "--key", json.dumps({"user_hash": {"S": account}}),
               "--consistent-read")
    return (item or {}).get("Item")


def account_rows(account):
    return {"auth": row(DEV["auth"], account), "billing": row(DEV["billing"], account)}


def stable(item):
    """A billing or auth row without the fields that move with a clear."""
    return None if item is None else {k: v for k, v in item.items() if k not in ("storage_used_bytes", "updated_at")}


def counter(item):
    return int(((item or {}).get("storage_used_bytes") or {}).get("N", "0"))


def clear(args, account, database, *flags, expect_exit=0):
    """Run the clear command of exemem-infra on DEV. Its output holds counts only."""
    started = time.monotonic()
    done = subprocess.run([sys.executable, str(args.clear_script), "--env", "dev", "--account", account,
                           "--database", database, *flags], capture_output=True, text=True, timeout=3600, check=False,
                          env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    seconds = time.monotonic() - started
    for line in (done.stdout + done.stderr).splitlines():
        print("    clear> " + line[:200], flush=True)
    require(done.returncode == expect_exit, f"the clear command exited {done.returncode}, expected {expect_exit}")
    return done.stdout, seconds


def count_of(text, label):
    for line in text.splitlines():
        if line.strip().startswith(label):
            return int(line.split(":")[1].split()[0])
    raise RuntimeError(f"the plan has no line {label!r}")


def plan_counts(text):
    return {name: count_of(text, name + ":") for name in ("rows to delete", "streams", "objects")}


def cli_text(device, *arguments):
    env = {**device.cli_env(), "LASTDB_SOCKET_PATH": str(device.node.socket), "LASTDB_HOME": str(device.node.home)}
    done = subprocess.run([str(device.cli), *arguments], capture_output=True, text=True, timeout=120, check=False, env=env)
    return done.stdout


def published(device):
    """The first snapshot is on the relay and nothing waits to upload (a copied home has spool head 0)."""
    state, sync = device.spool_state(), device.sync_status()
    return bool(state) and (device.log_dir() / "snapshot-last.json").exists() and state["head"] == state["acked"] \
        and not (isinstance(sync, dict) and sync.get("last_error")) and not isinstance(sync, str)


def account_of_database(database):
    """The account of a database: the hash of the publisher key in its `meta#relay` row (read-only)."""
    import hashlib
    item = aws("dynamodb", "get-item", "--table-name", "ExememMutationLog-dev", "--key", json.dumps(
        {"database_id": {"S": database}, "record_id": {"S": "meta#relay"}}), "--consistent-read").get("Item")
    require(item is not None, "the relay holds no publisher record of the database")
    return hashlib.sha256(bytes.fromhex(item["publisher_node_key"]["S"])).digest()[:16].hex()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--clear-script", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path, help="a fresh scratch directory")
    parser.add_argument("--order", choices=("refuse-first", "clear-first"), default="refuse-first",
                        help="refuse-first: the new home meets the old backup, then the clear. clear-first: the clear, then the new home connects")
    parser.add_argument("--small", type=int, default=20)
    parser.add_argument("--per-small", type=int, default=50)
    parser.add_argument("--big", type=int, default=300)
    parser.add_argument("--files", type=int, default=3)
    args = parser.parse_args()
    out = args.output
    out.mkdir(parents=True)
    work = Path(tempfile.mkdtemp(prefix="clear-proof-", dir=out))
    previous = upgrade_proof.fetch_release(work, TAG)
    origin = relay_origin()
    relay = DeployedRelay(origin)
    old_args = argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]),
                                  revision=previous["source_git_oid"])
    old = Device("old-owner", old_args, out, relay)
    old.node.version_marker = previous["version"]
    new, third = Device("new-owner", args, out, relay), Device("third-from-phrase", args, out, relay)
    # A bundle of the nightly workflow reports its version, not `bench-<revision>`.
    version = subprocess.run([str(args.cli), "--version"], capture_output=True, text=True, check=True).stdout.split()[-1]
    for device in (new, third):
        device.node.version_marker = version
    account = database = shared = None
    result = "FAIL"
    try:
        # 1. The old build backs up to DEV.
        phrase = old.init()
        connected = old.run(["--data-dir", str(old.node.home), "backup", "connect", "--env", "dev", "--json"])
        reply_account = connected.get("account_id") or connected.get("user_hash")
        print(f"1a. old build {previous['version']} registered a DEV account; the reply names: "
              f"{','.join(sorted(k for k in connected if k not in ('api_key', 'key', 'token')))}", flush=True)
        old.start()
        database = old.database
        media = work / "media"
        media.mkdir(mode=0o700)
        records = seed(old.node, media, small=args.small, per_small=args.per_small, big=args.big, nfiles=args.files)
        wait("the old build to upload every write", old.synced_up, seconds=1800)
        old.snapshot_now()
        print(f"1b. the old build holds {records} records, all on the DEV relay, snapshot published "
              f"(database {database[:12]}...)", flush=True)
        account = account_of_database(database)
        require(reply_account in (None, account), "the registered account is not the publisher of the database")
        print(f"1c. the account of the database is {account[:8]}... (the hash of its publisher key)", flush=True)

        # 2. The same identity on a new home, the build under test, the same relay and account.
        new.node.home.mkdir(mode=0o700)
        shutil.copy2(old.node.home / "identity.key", new.node.home / "identity.key")
        new.node.environment.pop("LASTDB_RELAY_URL")
        new.start()
        files = work / "files"
        files.mkdir(mode=0o700)
        (work / "third-files").mkdir(mode=0o700)
        copied = copy(old.node, new.node, "copy", files, work / "copy.json")
        copy(old.node, new.node, "verify", files, work / "verify.json")
        old.stop()
        new.stop()
        require(new.database == database, "the new home has another default database id")
        print(f"2a. copied {copied['records_copied']} records to a new home with the same identity (no relay)", flush=True)
        refuse_first = args.order == "refuse-first"
        if refuse_first:
            new.run(["--data-dir", str(new.node.home), "backup", "connect", "--env", "dev", "--json"])
            started = time.monotonic()
            new.point_at(relay.url)
            print(f"2b. the build under test started on the new home with the DEV relay "
                  f"({time.monotonic() - started:.1f} s to serve)", flush=True)
            seen = None
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                sync = new.sync_status()
                seen = str(sync.get("last_error") if isinstance(sync, dict) else sync)
                if REFUSAL in seen:
                    break
                time.sleep(2)
            require(REFUSAL in str(seen), f"the new home was not refused as expected: {seen[:300]}")
            print(f"2c. REFUSED: {seen[:200]}  (snapshot published: {published(new)})", flush=True)

            # A second database of the same account, made on the new home.
            shared = new.node.call("/api/databases", {"name": "clear-proof-second", "sharingMode": "whole_database"})[0]["database"]["id"]
            system_seed(new.node, definition(SHARED, "Hash", FIELDS, description_prefix="Clear proof "), database_id=shared)
            write_in(new, shared, [create(SHARED, f"k{n}", "before") for n in range(6)])
            wait("the second database to upload", uploaded(new, shared), seconds=300)
            second_before = new.records(SHARED, shared)
            print(f"2d. a second database of the account ({shared[:12]}...) holds {len(second_before)} records, synced", flush=True)
            new.stop()
        else:
            print("2b. clear-first: the new home has not been connected to the relay yet", flush=True)
        before_rows = account_rows(account)

        # 3. The clear.
        plan_text, seconds = clear(args, account, database)
        plan = plan_counts(plan_text)
        print(f"3a. dry run: {plan} ({seconds:.1f} s)", flush=True)
        if shared:
            second_plan, _ = clear(args, account, shared, "--allow-members")
            second_counts = plan_counts(second_plan)
        clear(args, account, database, "--apply", "--expect-streams", str(plan["streams"] + 1), expect_exit=2)
        again, _ = clear(args, account, database)
        require(plan_counts(again) == plan, "a refused run changed what the relay holds")
        print("3b. a run with a wrong expected stream count refused and changed nothing", flush=True)
        applied, seconds = clear(args, account, database, "--apply", "--expect-streams", str(plan["streams"]),
                                 "--expect-objects", str(plan["objects"]))
        print(f"3c. APPLIED in {seconds:.1f} s ({plan['rows to delete']} rows, {plan['objects']} objects)", flush=True)
        require("verified: no row and no object" in applied, "the clear did not verify")
        nothing, _ = clear(args, account, database, "--apply")
        require("nothing to clear" in nothing, "the second run found something")
        print("3d. a second --apply found nothing and exited 0", flush=True)
        if shared:
            after_second, _ = clear(args, account, shared, "--allow-members")
            require(plan_counts(after_second) == second_counts, "the second database changed")

        # 4. The new node publishes.
        started = time.monotonic()
        if refuse_first:
            # The first start found the old streams and marked the database behind (restore-pending). The
            # relay is empty now, so that mark can never be satisfied: a local mark of the new home, removed
            # while its node is stopped.
            mark = new.node.home / "log-sync" / database / "restore-pending"
            require(mark.exists(), "the new home has no catch-up mark")
            print(f"4a. the new home holds a catch-up mark: {mark.read_text()[:60]}...; removing it (node stopped)", flush=True)
            mark.unlink()
            new.start()
        else:
            new.run(["--data-dir", str(new.node.home), "backup", "connect", "--env", "dev", "--json"])
            new.point_at(relay.url)
        served = time.monotonic() - started
        if refuse_first:
            # The mark is gone, but the node no longer asks for a first snapshot by itself (its status says
            # `snapshot_required: false`, spool 0 of 0): the operator asks for it.
            time.sleep(30)
            print(f"4b. after 30 s: snapshot published {published(new)}, snapshot_required "
                  f"{(new.spool_state() or {}).get('snapshot_required')}", flush=True)
            if not published(new):
                asked = time.monotonic()
                new.snapshot_now()
                print(f"4c. `lastdb backup snapshot --wait` published the first snapshot in {time.monotonic() - asked:.1f} s",
                      flush=True)
        wait("the new home to publish its first snapshot", lambda: published(new), seconds=600)
        took = time.monotonic() - started
        print(f"4. restarted the new node ({served:.1f} s to serve); first snapshot published and synced "
              f"{took:.1f} s after the restart", flush=True)
        for line in cli_text(new, "status").splitlines():
            if "loud" in line or "ync" in line or line.startswith("Snapshot"):
                print("    status> " + line.strip()[:200], flush=True)
        sync = new.sync_status()
        require(not (isinstance(sync, dict) and sync.get("last_error")), f"cloud sync reports an error: {sync}")

        # 5. A third home from the phrase alone.
        restored = third.restore(phrase)
        third.start()
        check = copy(new.node, third.node, "verify", work / "third-files", work / "third-verify.json")
        print(f"5. a third home restored from the recovery phrase alone ({restored.get('replayed')} entries replayed) "
              f"equals the new home: verify exit 0, {records} records", flush=True)

        # 6. The other database and the account.
        if shared:
            write_in(new, shared, [create(SHARED, f"a{n}", "after") for n in range(3)])
            wait("the second database to upload after the clear", uploaded(new, shared), seconds=300)
            second_after = new.records(SHARED, shared)
            require(len(second_after) == len(second_before) + 3 and all(second_after[k] == v for k, v in second_before.items()),
                    "the second database changed")
            print(f"6a. the second database reads and syncs ({len(second_after)} records)", flush=True)
        after_rows = account_rows(account)
        require(stable(after_rows["auth"]) == stable(before_rows["auth"]), "the account row changed")
        require(stable(after_rows["billing"]) == stable(before_rows["billing"]), "the billing row changed beyond its counter")
        print(f"6. the account row and the billing row (other than the counter "
              f"{counter(before_rows['billing'])} -> {counter(after_rows['billing'])}) are unchanged", flush=True)
        result = "PASS"
    finally:
        cleanup_owned((third, new, old))
        if account and (database or shared):
            for target in (database, shared):
                if target:
                    try:
                        clear(args, account, target, "--apply", "--allow-members")
                    except Exception as error:  # noqa: BLE001 report, the cleanup of the others goes on
                        print(f"cleanup of {target[:12]} failed: {error}", file=sys.stderr)
            final = counter(account_rows(account)["billing"])
            print(f"7. cleanup: billing counter of the throwaway account after clearing its databases: {final}", flush=True)
            if result == "PASS":
                require(final == 0, f"the counter is {final}, not 0: the release was not exact")
    print(f"RESULT {result}", flush=True)


if __name__ == "__main__":
    main()
