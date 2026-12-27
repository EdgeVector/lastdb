"""Node helpers for the live DEV Direct Sync proof.

Owner and member homes omit relay URL overrides so a `direct-r2-dev` daemon can
auto-mark a fresh enrolled home. Classic readers may set a relay URL so they
stay on the classic transport and use the public any->read driver.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import time
import uuid

from benchmarks.node import Node
from harness import node_key, send_unix_request
from record_runs import definition, require
import v1_records as v1

APP = "relayproof"
SCHEMA = "relayproof/Note"
WAIT_SECONDS = 180
R2_MODE = "direct-r2-home.json"


def wait(what, probe, seconds=WAIT_SECONDS):
    deadline, last = time.monotonic() + seconds, None
    while time.monotonic() < deadline:
        last = probe()
        if last:
            return last
        time.sleep(0.5)
    raise RuntimeError(f"timed out after {seconds}s waiting for {what}; last value {last!r}")


def keep_env(*extra):
    keep = {"LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE", *extra}
    return {key: value for key, value in os.environ.items()
            if key in keep or not key.startswith("LASTDB")}


class DirectHome:
    """One real node for Direct Sync. Connect before the first start."""

    def __init__(self, name, args, out, *, classic=False):
        self.name, self.db, self.key, self.cli = name, None, None, Path(args.cli)
        self.args = args
        self.phrase = None
        self.out = out / name
        self.out.mkdir(parents=True)
        environment = {
            "LASTDB_ENV": "dev",
            "LASTDB_DIRECT_R2_READ_ORIGIN": args.read_origin,
            "LASTDB_TTL_SWEEP_INTERVAL_SECS": "2",
        }
        if classic:
            # Keep classic transport so public any->read uses the R2 reader.
            environment["LASTDB_RELAY_URL"] = args.relay_url
        self.classic = classic
        self.node = Node(Path(args.daemon), args.revision, self.out, environment=environment,
                         version_marker=getattr(args, "version_marker", None))
        self.sock = Path(self.node.socket).with_name("apps.sock")
        self.node.home.rmdir()

    def offline_cli(self, *arguments, text=None):
        env = keep_env()
        env.update(LASTDB_HOME=str(self.node.home), LASTDB_ENV="dev",
                   LASTDB_DIRECT_R2_READ_ORIGIN=self.args.read_origin,
                   LASTDB_TELEMETRY="off")
        result = subprocess.run(
            [str(self.cli), "--data-dir", str(self.node.home), *arguments],
            input=text, capture_output=True, text=True, timeout=600, check=False, env=env)
        require(result.returncode == 0,
                f"{self.name}: lastdb {' '.join(arguments[:3])} failed: {result.stderr[-1500:]}")
        if not result.stdout.strip():
            return {}
        return json.loads(result.stdout[result.stdout.index("{"):])

    def init_home(self):
        phrase_path = self.out / "recovery-phrase.txt"
        self.offline_cli("admin", "backup", "init", "--into", str(self.node.home),
                         "--recovery-phrase-out", str(phrase_path), "--env", "dev", "--json")
        self.phrase = phrase_path.read_text().strip()
        phrase_path.unlink(missing_ok=True)
        return self.phrase

    def enroll(self):
        reply = self.offline_cli("cloud", "connect", "--dev", "--json")
        require(reply.get("credentials_saved") is True,
                f"{self.name} DEV enrollment failed: {reply!r}")
        return reply

    def restore_direct(self, phrase):
        require(not self.classic, "classic homes restore through the relay path")
        report = self.offline_cli(
            "cloud", "restore", "--sync-mode", "r2", "--env", "dev",
            "--recovery-phrase-stdin", "--into", str(self.node.home), "--json",
            text=phrase)
        found = report.get("databases") or []
        require(found and all(isinstance(row.get("database_id"), str)
                              and len(row["database_id"]) == 64 for row in found),
                f"{self.name}: direct restore did not report databases: {report!r}")
        return report

    def start(self):
        self.node.start()
        names = [SCHEMA]
        self.node.call("/api/apps/register", {
            "app_api_version": v1.contract.APP_API_VERSION, "app": APP,
            "access": {"read": names, "write": names, "extensions": ["databases"]}})
        self.key = node_key(self.node.socket)

    def marker_present(self):
        path = self.node.home / R2_MODE
        if not path.is_file():
            return False
        raw = json.loads(path.read_text())
        return isinstance(raw, str) and len(raw) == 64

    def require_direct_marker(self):
        require(self.marker_present(),
                f"{self.name}: expected auto-enabled direct-r2-home.json after start")

    def require_classic(self):
        require(not self.marker_present(),
                f"{self.name}: classic reader must not receive a direct-R2 marker")

    def post(self, path, body, extra_headers=None, method="POST"):
        headers = {"Content-Type": "application/json", "X-LastDB-App": APP}
        if extra_headers:
            headers.update(extra_headers)
        status, raw, _, _, _ = send_unix_request(self.sock, method, path, body, headers)
        try:
            return status, (json.loads(raw) if raw else {})
        except json.JSONDecodeError:
            return status, {"raw": raw[:300].decode("utf-8", "replace")}

    def act(self, expect=200, **body):
        status, reply = self.post("/app/x/databases", body)
        require(status == expect, f"{self.name} {body.get('action')}: HTTP {status} {reply!r}")
        return reply

    def row(self, key, database=None):
        database = self.db if database is None else database
        status, reply = self.post("/app/read", {
            "reads": [v1.point(SCHEMA, {"hash": key}, database=database)]})
        if status != 200:
            return None
        records = (reply.get("results") or [{}])[0].get("records") or []
        return records[0] if records else None

    def write_note(self, key, note, database=None):
        database = self.db if database is None else database
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=database)
        status, reply = self.post("/app/write", v1.contract.write_request([item]))
        require(status == 200 and reply.get("written") == 1,
                f"{self.name} write {key}: HTTP {status} {reply!r}")

    def declare(self, database):
        schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Direct Sync DEV ")
        self.act(action="declare_schema", database=database, schema=schema)

    def propose(self, key, note):
        mid = str(uuid.uuid4())
        item = {"schema": SCHEMA, "op": "create", "key": {"hash": key},
                "record": {"id": key, "note": note}}
        status, reply = self.post(
            "/app/write", {"database": self.db, "mutations": [item]},
            extra_headers={"Idempotency-Key": mid})
        require(status == 202 and reply.get("status") == "pending" and reply.get("mutation_id") == mid,
                f"{self.name} propose {key}: HTTP {status} {reply!r}")
        return mid

    def status(self, mid):
        status, reply = self.post("/app/x/databases", {
            "action": "write_status", "database": self.db, "mutation_id": mid})
        return reply.get("status") if status == 200 else f"HTTP {status}"

    def progress_ready(self, database):
        home = self.node.home
        personal = json.loads((home / R2_MODE).read_text()) if (home / R2_MODE).is_file() else None
        if personal == database:
            return (home / "direct-r2-ready.json").is_file()
        return (home / "direct-r2" / database / "ready.json").is_file()


def converge(members, key, note, created_by, updated_by, database=None):
    def ready():
        rows = []
        for member in members:
            db = member.db if database is None else database
            row = member.row(key, database=db)
            if not row:
                return None
            held = row.get("record") or {}
            if (held.get("note") != note or row.get("created_by") != created_by
                    or row.get("updated_by") != updated_by):
                return None
            rows.append(row)
        return rows

    return wait(f"converge {key}={note!r}", ready)


def dump(members):
    for member in members:
        print(f"{member.name} key={str(member.key)[:8] if member.key else None}", flush=True)
        print(f"{member.name} marker={member.marker_present()}", flush=True)
        path = member.out / "node.log"
        log = path.read_text().splitlines() if path.is_file() else []
        print(f"{member.name} log (last 25 warnings):", flush=True)
        print("\n".join([line for line in log if "WARN" in line or "ERROR" in line][-25:]),
              flush=True)
