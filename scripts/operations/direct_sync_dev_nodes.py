"""Isolated real nodes and transport evidence for the Direct Sync proof, live DEV or a local relay."""
from __future__ import annotations

import hashlib
import hmac
import json
from pathlib import Path
import re
import shutil
import subprocess
import time
import uuid

from benchmarks.node import Node
from harness import node_key, send_unix_request
from record_runs import definition, held, require
import v1_records as v1

APP = "relayproof"
SCHEMA = "relayproof/Note"
WAIT_SECONDS = 180
POLL_SECONDS = 0.1
WAKE_SECONDS = 1.0
R2_MODE = "direct-r2-home.json"
CREDENTIALS = ("cloud-credentials.json", ".native_backup_credentials.pending",
               ".native_backup_registration.json")


def is_hex(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def derive(key, label, context):
    """HKDF-SHA256 as used by the Unified crypto contract."""
    extracted = hmac.new(bytes(32), key, hashlib.sha256).digest()
    info = label.encode() + b"\x00" + context + b"\x01"
    return hmac.new(extracted, info, hashlib.sha256).digest()


def json_lines(path):
    if not path.is_file():
        return []
    data = path.read_bytes()
    # A writer may still be appending the final line.
    complete = data[:data.rfind(b"\n") + 1]
    rows = [json.loads(line) for line in complete.splitlines() if line]
    for row in rows:
        require(isinstance(row, dict) and row.get("version") == 1,
                "unsupported transport evidence record")
        require(not row.get("truncated"), "transport evidence was truncated")
    return rows


def object_kind(path):
    if not isinstance(path, str):
        return None
    parts = path.split("/")
    if len(parts) == 5 and parts[:3] == ["r2-sync", "v1", "o"] and parts[4] == "inventory":
        return "inventory"
    if len(parts) >= 5 and parts[:3] == ["r2-sync", "v1", "p"]:
        tail = parts[4:]
    elif len(parts) >= 7 and parts[:3] == ["r2-sync", "v1", "o"] and parts[4] == "d":
        tail = parts[6:]
        if len(tail) in (4, 5) and tail[0] == "g":
            tail = tail[2:]
    else:
        return None
    if len(tail) == 1 and tail[0] in ("latest", "streams", "grants"):
        return tail[0]
    if len(tail) == 2 and tail[0] in ("facts", "end"):
        return {"facts": "facts", "end": "stream_end"}[tail[0]]
    if len(tail) == 3 and tail[0] == "snapshot":
        return {"manifests": "snapshot_manifest", "files": "snapshot_file"}.get(tail[1])
    return "bundle" if len(tail) == 3 and tail[0] == "published" else None


def wait(what, probe, nodes=(), seconds=WAIT_SECONDS):
    deadline = time.monotonic() + seconds
    while True:
        for node in nodes:
            node.check_alive()
        result = probe()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out after {seconds}s waiting for {what}")
        for node in nodes:
            node.wake()
        time.sleep(POLL_SECONDS)


def error_code(reply):
    error = reply.get("error") if isinstance(reply, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", code) else "unknown"


class DirectHome:
    """One generated home. Its private root also holds transfer evidence and attachments."""

    def __init__(self, name, args, out):
        self.name, self.db, self.key, self.cli = name, None, None, Path(args.cli)
        self.args = args
        self.phrase = None
        self.secrets = set()
        self.last_wake = 0.0
        self.out = out / name
        self.out.mkdir(mode=0o700, parents=True)
        self.local = args.reference_relay is not None
        environment = {"LASTDB_ENV": "dev", "LASTDB_TELEMETRY": "off"}
        # A local relay serves the reads too, and a node must ask for Direct Sync with it.
        environment.update({"LASTDB_RELAY_URL": args.relay_url} if self.local
                           else {"LASTDB_DIRECT_R2_READ_ORIGIN": args.read_origin})
        try:
            self.node = Node(Path(args.daemon), args.revision, self.out, environment=environment,
                             arguments=("--sync-mode", "r2") if self.local else (),
                             version_marker=getattr(args, "version_marker", None))
        except BaseException:
            shutil.rmtree(self.out, ignore_errors=True)
            raise
        self.trace = self.node.root / "direct-r2.jsonl"
        self.relay_prefix = self.node.root / "relay"
        self.node.environment.update({
            "LASTDB_DIRECT_R2_TRACE_FILE": str(self.trace),
            "LASTDB_RELAY_HTTP_METRICS_FILE": str(self.relay_prefix),
        })
        self.sock = Path(self.node.socket).with_name("apps.sock")

    def direct_cli_environment(self):
        env = self.node.daemon_env()
        env["LASTDB_SOCKET_PATH"] = str(self.node.socket)
        return env

    def offline_cli(self, *arguments, text=None):
        """Run a command that names its new home with --into."""
        result = subprocess.run(
            [str(self.cli), *arguments], input=text, capture_output=True, text=True,
            timeout=600, check=False, env=self.direct_cli_environment())
        require(result.returncode == 0,
                f"{self.name}: lastdb {' '.join(arguments[:3])} failed: {result.stderr[-1500:]}")
        start = result.stdout.find("{")
        require(start >= 0, f"{self.name}: lastdb {' '.join(arguments[:3])} returned no JSON")
        return json.loads(result.stdout[start:])

    def init_home(self):
        home = self.node.home
        home.rmdir()
        phrase_path = home / "recovery-phrase.txt"
        self.offline_cli("admin", "backup", "init", "--into", str(home),
                         "--recovery-phrase-out", str(phrase_path), "--env", "dev", "--json")
        self.phrase = phrase_path.read_text().strip()
        require(bool(self.phrase), f"{self.name}: initialization returned no recovery phrase")
        self.secrets.add(self.phrase)
        phrase_path.unlink()

    def enroll(self):
        if self.local:
            # The local relay has no accounts: this setting makes the node an owner on it.
            self.node.environment["LASTDB_DEV_LOCAL_RELAY"] = "1"
            if self.node.process is not None:
                self.node.stop()
                self.start()
                self.wake(force=True)
            return
        from shared_proof_relay import enroll_publisher
        reply = enroll_publisher(self, "dev", direct=True)
        require(isinstance(reply, dict) and reply.get("credentials_saved") is True,
                f"{self.name}: DEV enrollment did not save credentials")
        saved = json.loads((self.node.home / CREDENTIALS[0]).read_text())
        if isinstance(saved.get("api_key"), str) and saved["api_key"]:
            self.secrets.add(saved["api_key"])
        connection = saved.get("connection") or {}
        require(saved.get("api_url", "").rstrip("/") == self.args.relay_url
                and connection.get("environment") == "dev",
                f"{self.name}: saved enrollment does not match the selected DEV relay")
        self.wake(force=True)

    def restore_direct(self, phrase):
        self.secrets.add(phrase)
        home = self.node.home
        home.rmdir()
        return self.offline_cli("cloud", "restore", "--recovery-phrase-stdin",
                                "--into", str(home), "--json", text=phrase)

    def start(self):
        self.node.start()
        self.node.call("/api/apps/register", {
            "app_api_version": v1.contract.APP_API_VERSION, "app": APP,
            "access": {"read": [SCHEMA], "write": [SCHEMA], "extensions": ["databases"]}})
        self.key = node_key(self.node.socket)

    def check_alive(self):
        process = self.node.process
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"{self.name}: daemon exited with code {process.returncode}")

    def wake(self, force=False):
        process, now = self.node.process, time.monotonic()
        if process is None or process.poll() is not None or (not force and now - self.last_wake < WAKE_SECONDS):
            return
        self.last_wake = now
        self.node.call("/api/v2/cloud/wake", method="POST")

    def seed(self):
        seed = (self.node.home / "identity.key").read_bytes()
        require(len(seed) == 32, f"{self.name}: invalid identity file")
        return seed

    def locator(self):
        return derive(self.seed(), "r2.sync.v1.locator", b"owner").hex()

    def require_direct_marker(self):
        path = self.node.home / R2_MODE
        require(path.is_file(), f"{self.name}: Direct Sync was not enabled automatically")
        marker = json.loads(path.read_text())
        require(is_hex(marker), f"{self.name}: invalid Direct Sync marker")
        if self.local:
            return marker
        env = self.node.daemon_env()
        require(not any(name in env for name in (
            "LASTDB_RELAY_URL", "LASTDB_PROD_RELAY_URL", "LASTDB_DEV_LOCAL_RELAY")),
            f"{self.name}: daemon has a relay override")
        require(not self.node.arguments, f"{self.name}: daemon has additional startup arguments")
        return marker

    def require_unenrolled(self):
        present = [name for name in CREDENTIALS if (self.node.home / name).exists()]
        require(not present and "LASTDB_DEV_LOCAL_RELAY" not in self.node.environment,
                f"{self.name}: home is enrolled")

    def journal(self, database, kind):
        home = self.node.home
        if json.loads((home / R2_MODE).read_text()) == database:
            return home / f"direct-r2-{kind}.json"
        return home / "direct-r2" / database / f"{kind}.json"

    def drained(self, database):
        if not self.journal(database, "ready").is_file():
            return False
        if self.journal(database, "bundle").exists():
            return False
        status = self.node.call("/api/v2/status")[0]["status"]
        row = next((r for r in status["databases"]["all"] if r["id"] == database), None)
        return bool(row and row.get("state") == "open"
                    and row["spool_acked"] >= row["spool_head"]
                    and not row.get("requires_recovery"))

    def progress_info(self, database):
        path = self.journal(database, "progress")
        return json.loads(path.read_text()) if path.is_file() else {}

    def transfers(self, method=None, owner=None, database=None, kinds=None, since=0):
        rows = json_lines(self.trace)[since:]
        found = []
        db_prefix = self.progress_info(database).get("prefix") if database is not None else None
        for row in rows:
            path = row.get("object")
            if method is not None and row.get("method") != method:
                continue
            if owner is not None:
                if not isinstance(path, str):
                    continue
                traced = f"r2-sync/v1/o/{hashlib.sha256(owner.encode()).hexdigest()}/"
                legacy = traced + (f"d/{database}/" if database is not None else "")
                if path.startswith(legacy):
                    row = {**row, "object": f"r2-sync/v1/o/{owner}/" + path[len(traced):]}
                elif db_prefix and path.startswith(f"r2-sync/v1/p/{hashlib.sha256(db_prefix.encode()).hexdigest()}/"):
                    row = {**row, "object": f"r2-sync/v1/p/{db_prefix}/" + path.split("/", 4)[4]}
                else:
                    continue
            if kinds is not None and object_kind(path) not in kinds:
                continue
            found.append(row)
        return found

    def failures(self):
        """The last distinct reasons the daemon recorded, and its own stop and start lines."""
        rows = [f"{r.get('stage')}: {r['failure']}" for r in json_lines(self.trace) if r.get("failure")]
        log = self.out / "node.log"
        lines = log.read_text(errors="replace").splitlines() if log.is_file() else []
        said = [line for line in lines if line.startswith("lastdbd: ") or "severity=ERROR" in line]
        return list(dict.fromkeys(rows))[-8:] + said[-8:]

    def reads(self, owner, database=None, kinds=None, since=0):
        rows = self.transfers("GET", owner, database, kinds, since)
        for row in rows:
            require(row.get("origin") == self.args.read_origin,
                    f"{self.name}: Direct Sync read used another origin")
        return [row for row in rows if row.get("success") is True and row.get("bytes", 0) > 0]

    def uploads(self, owner, database=None, kinds=None, since=0):
        return [row for row in self.transfers("PUT", owner, database, kinds, since)
                if row.get("success") is True and row.get("bytes", 0) > 0]

    def relay(self, route=None):
        rows = []
        for path in sorted(self.relay_prefix.parent.glob(self.relay_prefix.name + ".*.jsonl")):
            rows.extend(json_lines(path))
        return rows if route is None else [row for row in rows if row.get("route") == route]

    def relay_count(self, route):
        return sum(1 for row in self.relay(route)
                   if isinstance(row.get("status"), int) and 200 <= row["status"] < 300)

    def post(self, path, body):
        headers = {"Content-Type": "application/json", "X-LastDB-App": APP}
        status, raw, _, _, _ = send_unix_request(self.sock, "POST", path, body, headers)
        try:
            return status, (json.loads(raw) if raw else {})
        except json.JSONDecodeError:
            raise RuntimeError(f"{self.name}: {path} returned non-JSON HTTP {status}") from None

    def act(self, expect=200, **body):
        status, reply = self.post("/app/x/databases", body)
        require(status == expect,
                f"{self.name} {body.get('action')}: HTTP {status} ({error_code(reply)})")
        return reply

    def databases(self):
        return {row["id"]: row for row in self.act(action="list")["databases"]}

    def row(self, key, database):
        status, reply = self.post("/app/read", {"reads": [v1.point(SCHEMA, {"hash": key}, database=database)]})
        records = (reply.get("results") or [{}])[0].get("records") or [] if status == 200 else []
        return records[0] if records else None

    def send_note(self, database, key, note, *, proposal=False):
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=database)
        body = v1.contract.write_request([item])
        if not proposal:
            return self.post("/app/write", body)
        mid = str(uuid.uuid4())
        headers = {"Content-Type": "application/json", "X-LastDB-App": APP, "Idempotency-Key": mid}
        status, raw, _, _, _ = send_unix_request(self.sock, "POST", "/app/write", body, headers)
        reply = json.loads(raw) if raw else {}
        return status, reply, mid

    def write_note(self, database, key, note):
        status, reply = self.send_note(database, key, note)
        require(status == 200 and reply.get("written") == 1,
                f"{self.name} write {key}: HTTP {status} ({error_code(reply)})")

    def propose(self, database, key, note):
        status, reply, mid = self.send_note(database, key, note, proposal=True)
        require(status == 202 and reply.get("status") == "pending"
                and reply.get("mutation_id") == mid,
                f"{self.name} proposal {key}: HTTP {status} ({error_code(reply)})")
        return mid

    def proposal_status(self, database, mid):
        status, reply = self.post("/app/x/databases", {
            "action": "write_status", "database": database, "mutation_id": mid})
        return reply.get("status") if status == 200 else None

    def declare(self, database):
        schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Direct Sync DEV ")
        self.act(action="declare_schema", database=database, schema=schema)

    def remember_secrets(self):
        home = self.node.home
        phrase = home / "recovery-phrase.txt"
        if phrase.is_file():
            value = phrase.read_text().strip()
            if value:
                self.secrets.add(value)
        for name in CREDENTIALS:
            path = home / name
            if path.is_file():
                try:
                    value = json.loads(path.read_text())
                except (ValueError, UnicodeError):
                    continue
                if isinstance(value, dict) and isinstance(value.get("api_key"), str) and value["api_key"]:
                    self.secrets.add(value["api_key"])
        identity = home / "identity.key"
        if identity.is_file():
            seed = identity.read_bytes()
            self.secrets.add(seed.hex())
            if len(seed) == 32:
                self.secrets.add(derive(seed, "r2.sync.v1.locator", b"owner").hex())

    def close(self):
        try:
            self.node.close()
        finally:
            if not self.node.root.exists():
                shutil.rmtree(self.out, ignore_errors=False)
            self.phrase = None
        require(not self.node.root.exists() and not self.out.exists(),
                f"{self.name}: local home or output remains after cleanup")


def matches(node, database, key, expected):
    note, author = expected
    row = node.row(key, database)
    return bool(row and held(row.get("record") or {}).get("id") == key
                and held(row.get("record") or {}).get("note") == note
                and row.get("created_by") == author and row.get("updated_by") == author)


def converge(nodes, database, expected, wake=()):
    """Wait until every node holds every named record with the expected author."""
    participants = list(dict.fromkeys([*nodes, *wake]))

    def ready():
        return all(matches(node, database, key, value)
                   for node in nodes for key, value in expected.items())

    wait(f"{', '.join(node.name for node in nodes)} to hold {len(expected)} records "
         f"in database {database[:12]}", ready, participants)
