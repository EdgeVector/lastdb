"""Real nodes, the reference relay and record helpers for the proofs of Direct Sync on a local relay.

`Relay` runs the reference relay on a fixed port so it can stop and come back at one address.
`Device` is one real `lastdbd` with its own home, and reads the spool, the sync journals and peak memory.
"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from record_runs import held, require  # noqa: E402
import v1_records as v1  # noqa: E402

WAIT_SECONDS = 150
ALPHA, BETA = "proofmarkeralpha", "proofmarkerbeta"
SCHEMAS = (ALPHA, BETA)
FIELDS = ["id", "note"]
MARK = "pdp"
GAMMA = "proofmarkergamma"
EPSILON = "proofmarkerepsilon"
GROUPS = ("grp-x", "grp-y", "grp-f")
GAMMA_KEYS = ("g1", "g2", "g3", "f1")
FILE_MARK, NAME_MARK = "FILEMARK-9f3c2a71d4", "NAMEMARK-5be10c88a2"
MEBIBYTE = 1024 * 1024
# An address where no relay answers: a device that points there is cut off from the relay.
OFFLINE_URL = "http://127.0.0.1:1"
WAKE_SECONDS = 1.0
# The running devices. A device looks for the writes of others when an app uses it or asks it to; `wait` asks.
RUNNING = []


def wait(what, probe, seconds=WAIT_SECONDS):
    """Poll until probe() is truthy, and wake every running device. A schema blocked by an in-progress
    drop is not ready yet."""
    deadline, last = time.monotonic() + seconds, None
    while time.monotonic() < deadline:
        try:
            last = probe()
        except RuntimeError as error:
            if "is blocked and cannot be queried" not in str(error):
                raise
            last = error
        if last and not isinstance(last, RuntimeError):
            return last
        for device in RUNNING:
            device.wake()
        time.sleep(1)
    raise RuntimeError(f"timed out after {seconds}s waiting for {what}; last value {last!r}")


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Relay:
    """The reference relay on a fixed port, so it can stop and come back at one address."""

    def __init__(self, binary, root, max_blob_bytes=None):
        self.binary, self.data, self.port = binary, root / "relay-data", free_port()
        self.max_blob_bytes = max_blob_bytes
        self.stderr = root / "relay.stderr"
        self.url = f"http://127.0.0.1:{self.port}"
        self.process = None

    def start(self):
        require(self.process is None, "the relay is already running")
        log = self.stderr.open("a")
        self.process = subprocess.Popen(
            [str(self.binary), "--listen", f"127.0.0.1:{self.port}", "--data-dir", str(self.data),
             *(["--max-blob-bytes", str(self.max_blob_bytes)] if self.max_blob_bytes else [])],
            stdout=subprocess.PIPE, stderr=log, text=True)
        require(self.process.stdout.readline().strip(), "the relay printed no address")

    def stop(self):
        if self.process is not None:
            self.process.terminate()
            self.process.wait(timeout=30)
            self.process = None


def relay_environment(url):
    """The settings that make a node an owner on a local relay, with no cloud account. Files travel by
    reference, as on LastDB Cloud: a restored home fetches a file when it is read."""
    return {"LASTDB_ENV": "dev", "LASTDB_TELEMETRY": "off", "LASTDB_RELAY_URL": url,
            "LASTDB_DEV_LOCAL_RELAY": "1", "LASTDB_NAMED_FILES_LOCAL": "1"}


class Device:
    """One real node. `home` is made by `backup init` or by `cloud restore`, then the daemon starts on it."""

    def __init__(self, name, args, out, relay, node_class=Node):  # PreviousBuildNode for an older build
        self.name, self.args, self.relay = name, args, relay
        self.out = out / name
        self.out.mkdir(parents=True)
        self.node = node_class(Path(args.daemon), args.revision, self.out,
                         environment=relay_environment(relay.url), version_marker=getattr(args, "version_marker", None))
        self.cli = Path(args.cli)
        self.node.home.rmdir()
        self.database, self.last_wake = None, 0.0

    def cli_env(self):
        return {k: v for k, v in os.environ.items() if k in ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE") or not k.startswith("LASTDB")}

    def run(self, arguments, text=None, env=None):
        result = subprocess.run([str(self.cli), *arguments], input=text, capture_output=True, text=True,
                                timeout=1800, check=False, env={**self.cli_env(), **(env or {})})
        require(result.returncode == 0, f"{self.name}: lastdb {' '.join(arguments[:3])} failed: {result.stderr[-1500:]}")
        return json.loads(result.stdout[result.stdout.index("{"):])

    def init(self):
        """A fresh home with a new identity. Returns the recovery phrase."""
        home = self.node.home
        self.run(["admin", "backup", "init", "--into", str(home), "--recovery-phrase-out",
                  str(home / "recovery-phrase.txt"), "--env", "dev", "--json"])
        return (home / "recovery-phrase.txt").read_text().strip()

    def restore(self, phrase):
        """Rebuild this home from the phrase and the relay. Returns the default database's row of the report."""
        report = self.run(["cloud", "restore", "--recovery-phrase-stdin", "--into", str(self.node.home), "--json"],
                          text=phrase, env=relay_environment(self.relay.url))
        found = report.get("databases") or [{}]
        require(all(isinstance(one.get("database"), str) and len(one["database"]) == 64 for one in found),
                f"{self.name}: the restore did not report a valid database id")
        return {**found[0], "databases": found, "peak_memory_bytes": report.get("peak_memory_bytes")}

    def snapshot_now(self):
        """Ask the running daemon for a snapshot and wait until it is on the relay. Returns the report."""
        return self.run(["cloud", "snapshot", "--wait"],
                        env=relay_environment(self.relay.url) | {
                            "LASTDB_SOCKET_PATH": str(self.node.socket), "LASTDB_HOME": str(self.node.home)})

    def start(self):
        self.node.start()
        registry = json.loads((self.node.home / "databases" / "registry.json").read_text())
        self.database = registry.get("default_id") or registry["owner"]["id"]
        RUNNING.append(self)

    def rest(self):
        """`wait` wakes this device no more."""
        if self in RUNNING:
            RUNNING.remove(self)

    def stop(self):
        self.rest()
        self.node.stop()

    def wake(self):
        """Ask the daemon to look at the relay now, at most once a second. Older builds have no such request."""
        now = time.monotonic()
        if (now - self.last_wake < WAKE_SECONDS or not getattr(self.node, "contract_bound", True)
                or self.node.process is None or self.node.process.poll() is not None
                or not self.journal("home").is_file()):
            return
        self.last_wake = now
        self.node.call("/api/v2/cloud/wake", method="POST")

    def point_at(self, url):
        """Restart the daemon with another relay address. Its home and its spool stay as they are."""
        self.stop()
        self.node.environment["LASTDB_RELAY_URL"] = url
        self.start()

    def crash(self):
        """Kill -9 the daemon. It gets no chance to flush or to clean up."""
        process = self.node.process
        require(process is not None, f"{self.name} is not running")
        self.rest()
        process.send_signal(signal.SIGKILL)
        process.wait(timeout=30)
        self.node.process = None
        self.node.log.close()
        self.node.log = None

    def log_dir(self):
        return self.node.home / "log-sync" / str(self.database)

    def store_dir(self):
        db_dir = self.node.home / "databases" / str(self.database) / "data"
        return db_dir if db_dir.exists() else self.node.home / "data"

    def old_spool_dir(self):
        """The spool folder of a build from before the spool moved into the store."""
        return self.store_dir() / "records" / "accepted-v1"

    def spool_state(self):
        """The spool (`head`, `acked`) from the daemon's status or an older build's folder; None if it is down."""
        folder = self.old_spool_dir()
        try:
            if folder.exists():
                state = json.loads((folder / "state.json").read_text())
                return {"head": state["head"], "acked": state["acked"], "pending": (folder / "pending.json").exists()}
            return self.node.call("/api/status")[0]["status"]["spool"]
        except Exception:  # noqa: BLE001 the node may be down: the caller waits or reports None
            return None

    def journal(self, kind):
        """A Direct Sync journal of the default database: `ready` once a snapshot of it is on the relay,
        `bundle` while an upload is under way. `home` marks a home of Direct Sync."""
        return self.node.home / f"direct-r2-{kind}.json"

    def published(self):
        """The relay holds a snapshot of the default database, and no upload is under way."""
        return self.journal("ready").is_file() and not self.journal("bundle").exists()

    def synced_up(self):
        """Every write the spool holds is on the relay. A build from before Direct Sync has the spool alone."""
        state = self.spool_state()
        return (state is not None and state["head"] > 0 and state["head"] == state["acked"]
                and (self.published() or not self.journal("home").is_file()))

    def peak_memory_bytes(self):
        """The peak resident memory of the daemon process since it started (VmHWM)."""
        status = Path(f"/proc/{self.node.process.pid}/status")
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
        raise RuntimeError(f"{self.name}: no VmHWM in {status}")

    def sync_status(self):
        """The cloud sync section of /api/status: the last error of each database's upload, or None."""
        try:
            return self.node.call("/api/status")[0]["status"]["cloud_sync"]
        except Exception as error:  # noqa: BLE001 the node may be down: the evidence is then the error
            return f"unavailable: {error}"

    def entries(self):
        return [f"  spool {self.spool_state()} journals "
                f"{sorted(path.name for path in self.node.home.glob('direct-r2-*.json'))}",
                f"  sync status {self.sync_status()}"]

    def warnings(self, all_lines=False):
        try:
            log = (self.out / "node.log").read_text().splitlines()
        except OSError:
            return []
        found = [line for line in log if "WARN" in line or "ERROR" in line]
        return found if all_lines else found[-25:]

    def device_id(self):
        return (self.node.home / "log-sync" / "device-id").read_text().strip()

    def write(self, mutations):
        v1.write_items(self.node, mutations)

    def change(self, mutations):
        v1.commit(self.node, mutations)

    def keys(self, schema, database=None):
        """Every key of one schema, from its key listing. `database` names the database by id."""
        keys, cursor = [], None
        while True:
            listing = v1.key_list(schema, limit=200, cursor=cursor, database=database)
            page = v1.read_items(self.node, [listing])[0]
            keys.extend(item["hash"] for item in page["keys"])
            cursor = page.get("next_cursor")
            if cursor is None:
                return keys

    def records(self, schema, database=None):
        """Every live record of one schema: key -> fields. Raises while the schema is missing."""
        keys = self.keys(schema, database)
        named = {} if database is None else {"database": database}
        points = [v1.point(schema, {"hash": key}, **named) for key in keys]
        rows = v1.flat_records(v1.read_all(self.node, points))
        return {row["key"]["hash"]: held(row["record"]) for row in rows}

    def snapshot(self):
        """Every live record of both schemas: (schema, key) -> fields. None while a schema is missing."""
        found = {}
        for schema in SCHEMAS:
            try:
                records = self.records(schema)
            except RuntimeError:
                return None
            found.update({(schema, key): fields for key, fields in records.items()})
        return found

    def has_schema(self, schema):
        try:
            self.keys(schema)
            return True
        except RuntimeError:
            return False


def note(schema, key, text):
    return {"id": key, "note": f"{MARK}-value-{schema[-5:]}-{key}-{text}"}


def create(schema, key, text):
    return v1.create_item(schema, {"hash": f"{MARK}-key-{key}"}, note(schema, f"{MARK}-key-{key}", text))


def replace(schema, key, text):
    name = f"{MARK}-key-{key}"
    return {"schema": schema, "op": "replace", "key": {"hash": name}, "record": note(schema, name, text)}


def delete(schema, key):
    return {"schema": schema, "op": "delete", "key": {"hash": f"{MARK}-key-{key}"}}


def expect(state, schema, key, text):
    name = f"{MARK}-key-{key}"
    state[(schema, name)] = note(schema, name, text)


def converged(devices, state):
    """Every device holds exactly `state`."""
    return all(device.snapshot() == state for device in devices)


def relay_files(relay):
    """Every file the relay stored."""
    return [path for path in relay.data.rglob("*") if path.is_file() and path.name != "presign.secret"]


def relay_holds_none(relay, secrets):
    """No stored relay byte holds any of `secrets`. Returns the count of files read."""
    files = relay_files(relay)
    require(files, "the relay stored no file")
    for path in files:
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            continue
        for secret in secrets:
            require(secret.encode() not in data, f"the relay file {path.name} holds {secret!r}")
    return len(files)


def prove_hidden(relay, state):
    """No record key, no record value and no schema name is in any byte the relay stored."""
    secrets = [ALPHA, BETA, f"{MARK}-key-", f"{MARK}-value-"]
    for (_schema, key), fields in state.items():
        secrets += [key, fields["note"]]
    return {"relay_files": relay_holds_none(relay, secrets)}
