#!/usr/bin/env python3
"""An app version that moves its alternate keys converts, in place, a database the version before it wrote.

An app moves from named alternate keys, whose values the app sent, to fields marked as alternate
keys, which LastDB computes. That schema update is one way: an update may remove a named key and
never adds one back, so an app rollback does not undo it. This proof runs the move on a real node
with synthetic data before the new version is published for people.

`lastdb app install` installs only what a registry list signed by the pinned registry key names,
and refuses a version whose publisher key differs from the installed one. So both commits are
listed on the DEV registry `next` channel, one after the other, under one DEV publisher key, and
the data node installs and upgrades through that list the way a machine does. PROD lists are never
written. The listing is withdrawn when the run ends.

Two real nodes of the build under test, each on a generated home:

- the data node. `lastdb app install` puts the version to move from on it (the code of the
  installed apps proof). The app's own commands write the data and every list and read command is
  recorded (app_key_move_data.py). `lastdb app upgrade` then installs the candidate over it. This
  is the first time this node sees the candidate's schemas.
- the publisher node, which holds no record. `lastdb app publish` fills the listing's access block
  with the schema versions its node holds, so the schemas of a commit are declared here first,
  from its manifest, and then that commit is published with the product's own command.

After the upgrade: every key is `ready` in the schema report, `lastdb admin alternate-keys check`
exits 0 with nothing missing or stale and no work left, no schema of the app declares a named
alternate key, every read command returns the same records as before (a different order is
reported and does not fail the run), and new writes, closes and reads work.

Environment: APP_MOVE_DEV_PUBLISHER_KEY is the base64 Ed25519 seed of the DEV-only account and
publisher key. APP_SOURCE_TOKEN reads private app repositories (optional).
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release")]
from benchmarks.node import Node  # noqa: E402
from harness import save_json  # noqa: E402
import app_key_move_data as data  # noqa: E402
from app_key_move_registry import Publisher, require  # noqa: E402
from app_key_move_report import compare, report  # noqa: E402
import installed_apps_commands as commands  # noqa: E402
import installed_apps_proof as installed  # noqa: E402
from stable_place import place_manifest_schemas  # noqa: E402

CHANNEL = "next"
DAMAGE = ("missing_rows", "rows_without_record", "rows_not_matching")
NODE_ENVIRONMENT = {"EXEMEM_API_URL": "http://127.0.0.1:9", "ENVIRONMENT": "dev", "EXEMEM_ENV": "dev"}


def git(environment, checkout, *arguments):
    result = subprocess.run(["git", "-C", str(checkout), *arguments], env=environment, text=True,
                            capture_output=True, timeout=180, check=False, stdin=subprocess.DEVNULL)
    require(result.returncode == 0, f"git {arguments[0]} failed: {result.stderr.strip()[-300:]}")
    return result.stdout.strip()


def app_schemas(node, app):
    """The schema report rows of one app, by name, with each definition and its marks."""
    report = node.call("/api/schemas?include_definition_ids=true&include_definitions=true")[0]
    return {row["name"]: row for row in report["schemas"] if row["name"].startswith(app + "/")}


def keys_of(rows):
    """Named alternate keys and marked fields of each schema: ({schema: [names]}, {schema: [fields]})."""
    named, marked = {}, {}
    for name, row in rows.items():
        keys = ((row.get("definition") or {}).get("record_keys") or {}).get("alternates") or {}
        marks = [field for field, mark in (row.get("field_keys") or {}).items() if "alternate_key" in (mark or {})]
        if keys:
            named[name] = sorted(keys)
        if marks:
            marked[name] = sorted(marks)
    return named, marked


class FillWatch(threading.Thread):
    """Reads the schema report while the upgrade runs: when the marks appear, and when every key is ready."""

    def __init__(self, node, app):
        super().__init__(daemon=True)
        self.node, self.app, self.done = node, app, threading.Event()
        self.marked_at = self.ready_at = None
        self.filling, self.errors = {}, 0

    def run(self):
        while not self.done.is_set() and self.ready_at is None:
            try:
                rows = app_schemas(self.node, self.app)
            except (OSError, RuntimeError, ValueError):
                self.errors += 1
                time.sleep(0.05)
                continue
            now = time.monotonic()
            states = {f"{name} {key}": state for name, row in rows.items()
                      for key, state in (row.get("key_states") or {}).items()}
            if self.marked_at is None and keys_of(rows)[1]:
                self.marked_at = now
            for key, state in states.items():
                if state.get("state") != "ready":
                    seen = self.filling.setdefault(key, {"records_total": 0})
                    seen["records_total"] = max(seen["records_total"], state.get("records_total") or 0)
            if self.marked_at is not None and all(state.get("state") == "ready" for state in states.values()):
                self.ready_at = now
            time.sleep(0.02)


def index_check(home, app, label):
    """`lastdb admin alternate-keys check` of every schema of the app: exit 0, no damage, no work left."""
    code, out = home.lastdb(f"index-check-{label}", ["alternate-keys", "check", "--json"], group="admin", timeout=300)
    try:
        reply = json.loads(out)
        rows = {row["schema"]: row for row in reply["schemas"] if row["schema"].startswith(app + "/")}
    except (ValueError, KeyError, TypeError):
        raise RuntimeError(f"{label}: the index check printed no report: {home.tail('index-check-' + label)}") from None
    damaged = {name: {kind: row.get(kind) for kind in DAMAGE} for name, row in rows.items()
               if any(row.get(kind) for kind in DAMAGE)}
    require(code == 0 and not damaged and not reply.get("work"),
            f"{label}: lastdb admin alternate-keys check exited {code}; damage {damaged!r}; work left {reply.get('work')!r}")
    return {name: {kind: row.get(kind) for kind in ("alternate_keys", "records", "rows")} for name, row in rows.items()}


class Proof:
    def __init__(self, args, publisher):
        self.args, self.publisher, self.app, self.result = args, publisher, args.app, {}
        self.table = data.APPS[args.app]
        self.calls, self.lock = 0, threading.Lock()
        (args.output / "publisher").mkdir(mode=0o700)
        self.home = self.new_home(args.output)
        self.desk = self.new_home(args.output / "publisher")
        for home in (self.home, self.desk):
            home.secrets += [publisher.bearer, publisher.seed]

    def new_home(self, output):
        node = Node(self.args.daemon, self.args.revision, output, temporary_directory="/tmp", environment=NODE_ENVIRONMENT)
        # `lastdb app` finds the node at <home>/data/folddb.sock, and the app socket beside it.
        node.socket = node.home / "data" / "folddb.sock"
        return installed.Home(node, self.args.cli, output)

    def run(self, argv, stdin=None, retries=0):
        """One installed command of the app on the data node. Returns its stdout."""
        link = [str(self.home.links / argv[0]), *argv[1:]]
        for attempt in range(retries + 1):
            code, out, err = commands.run_one(link, self.home.environment, self.home.output, stdin, 120)
            with self.lock:
                self.calls += 1
            if code == 0:
                return out
            time.sleep(0.2 * (attempt + 1))
        tail = " | ".join((err or out).strip().splitlines()[-4:])
        raise RuntimeError(f"`{' '.join(argv)[:200]}` exited {code}: {self.home.scrub(tail)[:600]}")

    def listed_sha(self, home):
        code, out = home.lastdb("list-dev", ["list", "--env", "dev", "--channel", CHANNEL, "--json"], keep=False)
        require(code == 0, f"the DEV {CHANNEL} list could not be read: {home.tail('list-dev')}")
        return next((entry["sha"] for entry in json.loads(out)["apps"] if entry["app_id"] == self.app), None)

    def publish(self, checkout, commit, label):
        """Declare the schemas of one commit on the publisher node and list that commit on DEV `next`."""
        desk = self.desk
        git(desk.environment, checkout, "checkout", "--quiet", "--detach", commit)
        require(git(desk.environment, checkout, "rev-parse", "HEAD") == commit, f"the checkout is not at {commit}")
        manifest = json.loads((checkout / "lastdb-app.json").read_text())
        require(manifest.get("app_id") == self.app, f"the manifest at {commit} belongs to {manifest.get('app_id')!r}")
        place_manifest_schemas(desk.node, manifest)
        # The source URL comes from `git remote get-url`, so git reads no file that rewrites it.
        extra = {"EXEMEM_DEV_API_KEY": self.publisher.bearer, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
        code, _ = desk.lastdb(f"publish-{label}", ["publish", "--manifest", str(checkout / "lastdb-app.json"), "--env", "dev",
                                                  "--channel", CHANNEL, "--key-file", "-", "--json"],
                              stdin=self.publisher.seed, extra=extra)
        require(code == 0, f"lastdb app publish of the {label} commit exited {code}: {desk.tail('publish-' + label, 12)}")
        deadline = time.monotonic() + 30
        while self.listed_sha(self.home) != commit:
            require(time.monotonic() < deadline, f"the DEV {CHANNEL} list does not name {commit} after the publish")
            time.sleep(1)
        print(f"published the {label} commit {commit[:9]} (version {manifest.get('version')}) to DEV {CHANNEL}", flush=True)
        return manifest

    def receipt(self):
        return json.loads((self.home.apps / self.app / "current" / installed.RECEIPT).read_text())

    def before_move(self, checkout):
        args, result, home = self.args, self.result, self.home
        old = self.publish(checkout, args.from_commit, "from")
        seconds, error = installed.install(home, self.app, "public", CHANNEL, environment="dev")
        require(error is None, f"install of the version to move from failed: {error}")
        require(self.receipt()["sha"] == args.from_commit, "the installed version is not the commit to move from")
        named, marked = keys_of(app_schemas(home.node, self.app))
        require(named, f"version {old.get('version')} declares no named alternate key, so there is no move to prove")
        started = time.monotonic()
        written = self.table["write"](self.run, args.records)
        result["from"] = {"commit": args.from_commit, "version": old.get("version"), "install_seconds": seconds,
                          "named_keys": named, "marked_fields": marked, "write_commands": written,
                          "write_seconds": round(time.monotonic() - started, 1)}
        started = time.monotonic()
        before = self.table["reads"](self.run)
        result["from"].update(index=index_check(home, self.app, "before"), reads=len(before),
                              read_seconds=round(time.monotonic() - started, 1))
        print(f"version {old.get('version')} installed in {seconds}s with named keys {named}; {written} commands wrote the "
              f"data in {result['from']['write_seconds']}s; {len(before)} reads recorded; index {result['from']['index']}",
              flush=True)
        return before

    def move(self, checkout):
        args, result, home = self.args, self.result, self.home
        new = self.publish(checkout, args.candidate, "candidate")
        watch = FillWatch(home.node, self.app)
        watch.start()
        started = time.monotonic()
        code, _ = home.lastdb(f"{self.app}-upgrade", ["upgrade", self.app, "--env", "dev", "--channel", CHANNEL,
                                                      "--accept-install", "--json"], timeout=installed.INSTALL_SECONDS)
        ended = time.monotonic()
        try:
            require(code == 0, f"lastdb app upgrade to the candidate exited {code}: {home.tail(self.app + '-upgrade', 12)}")
            require(self.receipt()["sha"] == args.candidate, "the upgrade left another commit installed")
            deadline = time.monotonic() + 240
            while watch.ready_at is None:
                require(time.monotonic() < deadline and watch.is_alive(),
                        f"the keys were not all ready 240 s after the upgrade; seen filling: {watch.filling!r}")
                time.sleep(0.05)
        finally:
            watch.done.set()
            watch.join(timeout=10)
        named, marked = keys_of(app_schemas(home.node, self.app))
        require(not named, f"a named alternate key remains after the move: {named!r}")
        require(marked, "the candidate marks no field as an alternate key")
        result["candidate"] = {
            "commit": args.candidate, "version": new.get("version"), "upgrade_seconds": round(ended - started, 2),
            "marked_fields": marked, "named_keys": named, "keys_seen_filling": watch.filling,
            # From the first report that shows the marks to the first one with every key ready.
            "fill_seconds": round(watch.ready_at - watch.marked_at, 3),
            "ready_after_upgrade_returned_seconds": round(max(0.0, watch.ready_at - ended), 3),
            "index": index_check(home, self.app, "after")}
        print(f"upgrade to {new.get('version')} took {result['candidate']['upgrade_seconds']}s; keys ready "
              f"{result['candidate']['fill_seconds']}s after the marks appeared; index {result['candidate']['index']}",
              flush=True)

    def after_move(self, before):
        result, home = self.result, self.home
        started = time.monotonic()
        rows = compare(before, self.table["reads"](self.run))
        result["reads"] = rows
        result["candidate"]["read_seconds"] = round(time.monotonic() - started, 1)
        different = [row for row in rows if not row["same_records"]]
        require(not different, f"{len(different)} of {len(rows)} reads return other records after the move; the first: "
                               f"`{different[0]['label']}`: {different[0]['detail']}" if different else "")
        result["after"] = self.table["after"](self.run)
        result["candidate"]["index_after_new_writes"] = index_check(home, self.app, "after-writes")
        code, out = home.lastdb("status-check", ["status", self.app, "--check", "--json"], timeout=300)
        state = (json.loads(out)[0] if out.strip().startswith("[") else {})
        require(code == 0 and state.get("state") == "current",
                f"lastdb app status --check reports {state.get('state')!r}: {str(state.get('probe'))[:400]}")
        result["commands"] = self.calls

    def close(self):
        for home in (self.home, self.desk):
            try:
                home.scrub_output()
            finally:
                home.node.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for flag in ("--daemon", "--cli", "--output"):
        parser.add_argument(flag, type=Path, required=True)
    parser.add_argument("--revision", required=True, help="the build under test reports bench-<revision>")
    parser.add_argument("--app", required=True, choices=sorted(data.APPS))
    parser.add_argument("--from-commit", required=True, help="the app commit to move from (40 hex)")
    parser.add_argument("--candidate", required=True, help="the app commit that moves the keys (40 hex)")
    parser.add_argument("--records", type=int, default=300)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("run this product exercise in CI")
    for commit in (args.from_commit, args.candidate):
        if len(commit) != 40 or set(commit) - set("0123456789abcdef"):
            raise SystemExit("a commit is 40 lowercase hex characters")
    args.daemon, args.cli, args.output = args.daemon.resolve(strict=True), args.cli.resolve(strict=True), args.output.resolve()
    args.output.mkdir(mode=0o700, parents=True)
    publisher = Publisher(os.environ.get("APP_MOVE_DEV_PUBLISHER_KEY", ""))
    result = {"schema": "lastdb.app.key.move.proof.v1", "app": args.app, "from_commit": args.from_commit,
              "candidate_commit": args.candidate, "revision": args.revision, "publisher_key": publisher.public, "channel": CHANNEL}
    # A run that lost its runner leaves its listing. Take it out before this run starts.
    left = publisher.withdraw(args.app)
    if left:
        print(f"withdrew a listing an earlier run left: {left}", flush=True)
    proof, error = Proof(args, publisher), None
    proof.result = result
    try:
        for home in (proof.home, proof.desk):
            home.node.start()
        checkout = proof.desk.node.root / "app-source"
        git(proof.desk.environment, proof.desk.node.root, "clone", "--quiet", proof.table["source"], str(checkout))
        before = proof.before_move(checkout)
        proof.move(checkout)
        proof.after_move(before)
    except Exception as failure:  # the report and the cleanup run for every failure
        error = proof.home.scrub(str(failure) or type(failure).__name__)
    finally:
        try:
            gone = publisher.withdraw(args.app)
            require(proof.listed_sha(proof.home) is None, "the DEV list still names the app after the withdrawal")
            result["cleanup"] = f"withdrawn from {', '.join(gone) or 'no list'}; the DEV `{CHANNEL}` list no longer names the app"
        except Exception as failure:
            result["cleanup"] = "FAILED: " + proof.home.scrub(str(failure))
            error = error or result["cleanup"]
        result.update(passed=error is None, error=error)
        save_json(args.output / "app-key-move.json", result)
        report(result, error)
        proof.close()
    if error:
        raise SystemExit(f"FAIL {error}")
    print("App key move proof passed", flush=True)


if __name__ == "__main__":
    main()
