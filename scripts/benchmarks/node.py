"""Owned generated homes, bounded disk breakdown walks, and daemon socket RPCs."""

from __future__ import annotations

from collections import Counter
import http.client
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile
import threading
import time

_SCRIPTS = str(Path(__file__).resolve().parents[1])
if _SCRIPTS not in sys.path:
    sys.path.insert(0, _SCRIPTS)

import app_namespace  # noqa: E402
from dev.processes import launch_process  # noqa: E402
from harness import (  # noqa: E402
    append_step_summary, file_sha256 as file_hash, marker_format,
    poll_until, read_shutdown_receipt, save_json as save, send_unix_request,
    stop_process, verify_shutdown_receipt,
)
import v1_records as v1  # noqa: E402
from v1_records import contract  # noqa: E402

CATEGORIES = ("database", "other_home")
SIZES = ("logical_bytes", "allocated_bytes")


def has_drafts(body):
    """A /app/write body with a replace or delete that has no revision yet."""
    mutations = body.get("mutations") if isinstance(body, dict) else None
    return bool(mutations) and any(item["op"] != "create" and "revision" not in item for item in mutations)


def fill_revisions(send, mutations):
    """Read the current record of each replace or delete draft and fill its revision.

    A replace draft carries only the changed fields; they are laid over the
    current record. The reads are /app/read requests of at most 64 items.
    """
    drafts = [index for index, item in enumerate(mutations) if item["op"] != "create" and "revision" not in item]
    reads = [v1.point(mutations[index]["schema"], mutations[index]["key"]) for index in drafts]
    current = []
    for start in range(0, len(reads), v1.READ_LIMIT):
        request = contract.read_request(reads[start:start + v1.READ_LIMIT])
        reply = v1.reply_body(send(contract.route("read")["path"], request, receipt=True))
        for index, page in enumerate(contract.check_reply("read", 200, reply, request)["results"]):
            if "error" in page:
                raise RuntimeError(f"/app/read item {index}: {page['error']}")
            current.append(page["records"])
    filled = [dict(item) for item in mutations]
    for index, rows in zip(drafts, current):
        if len(rows) != 1:
            raise RuntimeError("a benchmark replace or delete names a key that is not one record")
        filled[index]["revision"] = rows[0]["revision"]
        if filled[index]["op"] == "replace":
            filled[index]["record"] = {**rows[0]["record"], **filled[index]["record"]}
    return contract.write_request(filled)


def write_drafts(send, mutations, on_conflict):
    """One /app/write of drafts. The elapsed time of `send` includes the revision reads."""
    for attempt in range(9):
        try:
            return send("/app/write", fill_revisions(send, mutations))
        except RuntimeError as error:
            if getattr(error, "status", None) != 409 or attempt == 8:
                raise
            on_conflict()
    raise RuntimeError("benchmark write did not commit")


class RecordProtocol:
    """Explicit benchmark-only client for current record operations."""

    def __init__(self):
        self.lock, self.totals = threading.Lock(), Counter()

    def status(self):
        with self.lock:
            return {"client": "benchmark /v1 write adapter", "totals": dict(self.totals),
                    "payload_cache": False, "retry_limit": 8,
                    "mutation_timing_includes_all_client_work": True}

    def call(self, exchange, path, body, *, transport=None, **options):
        started, physical = time.perf_counter_ns(), []

        def send(route, value, **overrides):
            metrics = {}
            settings = {**options, **overrides, "transport": metrics}
            # Distinct IDs retain every physical request in phase correlation.
            request_id = options.get("request_id")
            settings["request_id"] = f"{request_id}/rpc-{len(physical)}" if request_id else None
            try:
                return exchange(route, value, **settings)
            finally:
                physical.append({"path": route, "request_id": settings["request_id"], **metrics})

        try:
            decoded = json.loads(body) if isinstance(body, (bytes, bytearray)) else body
            if path == "/app/write" and has_drafts(decoded):
                # Drafts become one /app/write. Revision reads stay inside this elapsed time.
                def on_conflict():
                    with self.lock:
                        self.totals.update(conflicts=1, retries=1)
                result = write_drafts(send, decoded["mutations"], on_conflict)
            else:
                return send(path, body)
            return result[0], (time.perf_counter_ns() - started) / 1e6, result[2]
        finally:
            total = {name: sum(item.get(name, 0) for item in physical)
                     for name in ("request_body_bytes", "response_body_bytes")}
            total.update(rpc_count=len(physical), physical_requests=physical,
                         retries=sum(item.get("response_status") == 409 for item in physical))
            if transport is not None:
                transport.update(total)
            with self.lock:
                self.totals.update(logical_calls=1, physical_rpcs=len(physical), **{
                    name: total[name] for name in ("request_body_bytes", "response_body_bytes")})


def validate_breakdown(result):
    if set(result) != {*CATEGORIES, "whole_home"}:
        raise ValueError("The disk breakdown has incomplete categories")
    for category in (*CATEGORIES, "whole_home"):
        if (set(result[category]) != set(SIZES)
                or any(type(result[category][name]) is not int or result[category][name] < 0 for name in SIZES)):
            raise ValueError("The disk breakdown has invalid sizes")
    if any(result["whole_home"][name] != sum(result[category][name] for category in CATEGORIES) for name in SIZES):
        raise ValueError("The disk categories do not add to the whole home")


def usage(home):
    result = {name: dict.fromkeys(SIZES, 0) for name in (*CATEGORIES, "whole_home")}
    stack, entries, deadline = [(home, 0)], 0, time.monotonic() + 15
    while stack:
        parent, depth = stack.pop()
        if depth > 12 or time.monotonic() > deadline:
            raise RuntimeError("The owned-home size check exceeded its bound")
        try:
            for path in parent.iterdir():
                entries += 1
                if entries > 1_000_000 or time.monotonic() > deadline:
                    raise RuntimeError("The owned-home size check exceeded its bound")
                try:
                    info = path.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(info.st_mode):
                    raise RuntimeError("A generated home contains an unexpected symlink")
                if stat.S_ISDIR(info.st_mode):
                    stack.append((path, depth + 1))
                    continue
                if (not (stat.S_ISREG(info.st_mode) or stat.S_ISSOCK(info.st_mode))
                        or not hasattr(info, "st_blocks")):
                    raise RuntimeError("A generated home contains an unsupported disk entry")
                parts = path.relative_to(home).parts
                # `data` is the store of a baseline from before the one folder shape.
                is_db = parts[0] == "data" or (len(parts) >= 3 and parts[0] == "databases" and parts[2] == "data")
                category = "database" if is_db else "other_home"
                result[category]["logical_bytes"] += info.st_size
                result[category]["allocated_bytes"] += info.st_blocks * 512
        except FileNotFoundError:
            continue
    for name in SIZES:
        result["whole_home"][name] = sum(result[category][name] for category in CATEGORIES)
    validate_breakdown(result)
    return result


def home_format_line(output, manifest):
    """One summary line with the home format of each label, from home-format.json of each run."""
    found = {"baseline": set(), "candidate": set()}
    for run in manifest["runs"]:
        path = output / run["directory"] / "home-format.json"
        found[run["label"]].add(str(json.loads(path.read_text())["format"]) if path.exists() else "unreported")
    shown = {label: ", ".join(sorted(values)) or "unreported" for label, values in found.items()}
    return f"Home format: base **{shown['baseline']}**, candidate **{shown['candidate']}**."


def publish_summary(output, report, filename="summary.md"):
    output.mkdir(parents=True, exist_ok=True)
    (output / filename).write_text(report)
    append_step_summary(report)
    print(report)


class Node:
    def __init__(self, binary, revision, output, native_timing=False, workers=0, environment=None,
                 start_seconds=120, arguments=(), temporary_directory=None, record_protocol=False,
                 version_marker=None):
        self.binary, self.revision, self.output = binary, revision, output
        self.api_version = 0
        self.app_api_version = None
        # What the daemon's /api/version must contain. A build under test carries `bench-<revision>`;
        # a published build is named by the caller's explicit version.
        self.version_marker = f"bench-{revision}" if version_marker is None else version_marker
        if not self.version_marker:
            raise ValueError("The selected daemon version marker must not be empty")
        self.record_protocol = RecordProtocol() if record_protocol else None
        self.native_timing, self.workers = native_timing, workers
        self.environment = environment or {}
        self.arguments, self.start_seconds = tuple(arguments), start_seconds
        self.root = Path(tempfile.mkdtemp(prefix="ldb-bench-", dir=temporary_directory or "/tmp")).resolve()
        self.home, self.socket = self.root / "home", self.root / "q.sock"
        self.home.mkdir(mode=0o700)
        self.owner = {"pid": os.getpid(), "uid": os.getuid(), "root": str(self.root),
                      "inode": self.root.stat().st_ino, "generated_data_only": True}
        save(self.root / "owner.json", self.owner)
        save(output / "ownership.json", self.owner)
        self.process, self.log = None, None

    def fresh(self, output, **options):
        """Create an empty home with the same binary identity and the caller's own runtime options."""
        return Node(self.binary, self.revision, output, version_marker=self.version_marker, **options)

    def call(self, path, body=None, receipt=False, request_id=None, transport=None, timeout=60, *,
             method=None, check=True):
        """One owner-socket call checked against the contract. Return (reply, elapsed_ms, receipt).

        method defaults to GET without a body and POST with one; pass method="POST" for
        a POST route that takes no body. check=False sends a request that breaks the
        contract on purpose: the request is not checked and the node must refuse it with
        an ErrorEnvelope (harness.send_unix_request unchecked=True).
        """
        options = {"receipt": receipt, "request_id": request_id, "transport": transport, "timeout": timeout,
                   "method": method, "check": check}
        if self.record_protocol is not None:
            return self.record_protocol.call(self._exchange, path, body, **options)
        return self._exchange(path, body, **options)

    def read_version(self):
        """Identify the daemon after either direct launch or service installation."""
        version = self.call("/api/version")[0]
        self.api_version = version["api_version"]
        self.app_api_version = version["app_api_version"]
        self.untagged_reads = self._reads_untagged()
        return version

    def _reads_untagged(self):
        """Whether this build takes read items without `kind`. A comparison baseline is a main build
        at the same app API version as the candidate, so the version cannot tell; one read of an
        absent schema in the tagged form asks the build itself, before anything is measured. Only
        a build that refuses `kind` as an unknown field is sent the untagged form. Once main holds
        the tagged form, no baseline refuses it."""
        if self.app_api_version < app_namespace.BATCH_APP_API:
            return True
        probe = {"reads": [{"kind": "key", "schema": "benchmark-probe/Absent", "key": {"hash": "probe"}}]}
        status, raw, _, _, _ = send_unix_request(
            self.socket, "POST", self.wire_path("/app/read"), probe,
            {"Content-Type": "application/json", "X-LastDB-Client": "github-benchmark"},
            timeout=60, contract_check=False)
        return status == 400 and b"unknown field `kind`" in raw

    def wire_path(self, path):
        """Use the namespace advertised by the daemon, including previous releases."""
        return app_namespace.wire_path(path, self.app_api_version)

    def _exchange(self, path, body=None, receipt=False, request_id=None, transport=None, timeout=60,
                  method=None, check=True):
        method = method or ("GET" if body is None else "POST")
        sent = json.loads(body) if isinstance(body, (bytes, bytearray)) else body
        untagged = getattr(self, "untagged_reads", False) and app_namespace.alias_form(path) == "/app/read"
        if untagged:
            sent = body = app_namespace.previous_form(path, sent, app_namespace.BATCH_APP_API - 1)
            check = False
        wire_path = self.wire_path(path)
        try:
            operation = None if untagged else contract.operation_for(method, path)
        except contract.ContractError:
            if check:
                raise
            operation = None
        if check:
            contract.check_request(operation, sent)
        headers = {"Content-Type": "application/json", "X-LastDB-Client": "github-benchmark"}
        if receipt:
            headers["x-lastdb-read-receipt"] = "true"
        status, raw, resp_headers, elapsed, req_bytes = send_unix_request(
            self.socket, method, wire_path, body, headers, timeout=timeout, contract_check=False,
            unchecked=not check)
        if transport is not None:
            transport.update(request_body_bytes=req_bytes, response_body_bytes=len(raw),
                             rpc_count=1, response_status=status, latency_ms=elapsed)
        cost = resp_headers.get("x-lastdb-read-receipt")
        try:
            result = json.loads(raw)
        except json.JSONDecodeError as error:
            raise RuntimeError(f"{wire_path}: HTTP {status} returned non-JSON: {raw[:600]!r}") from error
        if operation is not None:
            contract.check_reply(operation, status, result, sent)
        elif status >= 400:
            contract.check_error_status(status, result, wire_path)
        if status != 200:
            error = RuntimeError(f"{wire_path}: HTTP {status}: {raw[:600]!r}")
            error.status = status
            raise error
        return result, elapsed, json.loads(cost) if cost else None

    def daemon_env(self, home=None):
        keep_lastdb = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
        environment = {k: v for k, v in os.environ.items()
                       if k in keep_lastdb or not k.startswith(("LASTDB", "FOLD", "SENTRY", "OBS_", "OTEL_"))}
        environment.update(LASTDB_ISOLATED_COPY="1", LASTDB_SUPPRESS_RECOVERY_PHRASE="1",
                           LASTDB_HOME=str(self.home if home is None else home),
                           RUST_MIN_STACK="16777216", **self.environment)
        if self.native_timing:
            environment["LASTDB_SNAPSHOT_TIMING"] = "1"
        if self.workers:
            environment["LASTDB_UDS_WORKERS"] = str(self.workers)
        return environment

    def start(self):
        if self.process is not None:
            raise RuntimeError("The owned daemon is already active")
        environment = self.daemon_env()
        self.log = (self.output / "node.log").open("a")
        self.process = launch_process(
            [str(self.binary), "--data-dir", str(self.home), "--socket-path", str(self.socket), *self.arguments],
            environment, self.log)

        def check_boot():
            if self.process.poll() is not None:
                raise RuntimeError("The owned daemon exited before health; inspect node.log")
            if not self.socket.exists():
                return False
            try:
                health, _, _ = self.call("/health")
                if health["status"] != "ok":
                    return False
                version = self.read_version()
            except (OSError, http.client.HTTPException):
                return False
            save(self.output / "version.json", version)
            if self.version_marker not in json.dumps(version):
                raise RuntimeError(f"Daemon identity mismatch for {self.output.name}: expected marker "
                                   f"{self.version_marker!r}, observed build {version.get('build')!r} "
                                   f"(selected revision {self.revision})")
            if self.workers:
                observed = self.call("/api/status")[0]["status"]["uds"]["workers"]
                save(self.output / "worker-config.json", {"requested": self.workers, "observed": observed})
                if observed != self.workers:
                    raise RuntimeError("The daemon worker count differs from the selected count")
            return True

        poll_until(self.start_seconds, check_boot, interval=0.05,
                   timeout_error="The owned daemon missed its health deadline")

    def stop(self):
        if self.process is None:
            return
        process = self.process
        forced = stop_process(process, timeout=45, kill_timeout=5)
        self.process = None
        if self.record_protocol is not None:
            save(self.output / "client-protocol.json", {"api_version": self.api_version, **self.record_protocol.status()})
        self.log.close()
        self.log = None
        receipt = read_shutdown_receipt(self.home)
        save(self.output / "shutdown.json", {"exit_code": process.returncode, "forced": forced, "receipt": receipt})
        if forced or process.returncode != 0 or not verify_shutdown_receipt(receipt, process.pid):
            raise RuntimeError("The owned daemon lacks a successful shutdown receipt")

    def close(self):
        try:
            self.stop()
        finally:
            if self.process is None:
                if (self.root.is_symlink() or self.root.stat().st_uid != os.getuid()
                        or self.root.stat().st_ino != self.owner["inode"]
                        or json.loads((self.root / "owner.json").read_text()) != self.owner):
                    raise RuntimeError("The owned home identity changed; refuse cleanup")
                shutil.rmtree(self.root)
                save(self.output / "cleanup.json", {"removed": str(self.root), "daemon_stopped": True})

    def memory_bytes(self):
        status = Path(f"/proc/{self.process.pid}/status") if self.process is not None else None
        if status is None or not status.exists():
            return None
        return next((int(line.split()[1]) * 1024 for line in status.read_text().splitlines()
                     if line.startswith("VmRSS:")), None)

    def store_dir(self):
        """The store of the default database. The baseline of a pair is the build before the one folder
        shape, whose store is `<home>/data`; the line goes with the first baseline that has the new shape."""
        registry = self.home / "databases" / "registry.json"
        if registry.is_file():
            store = self.home / "databases" / json.loads(registry.read_text())["default_id"] / "data"
            if store.is_dir():
                return store
        return self.home / "data"

    def marker(self):
        path = self.store_dir() / "home-format"
        return path.read_text() if path.exists() else None

    def home_format(self):
        return marker_format(self.marker())

    def disk_bytes(self):
        return self.disk_usage()["logical_bytes"]

    def disk_usage(self):
        return self.disk_breakdown()["whole_home"]

    def disk_breakdown(self):
        return usage(self.home)
