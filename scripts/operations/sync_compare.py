#!/usr/bin/env python3
"""Compare the relay path with Direct Sync on one synthetic database, on an isolated CI runner.

One writer makes a base, a snapshot of it, and then a tail of single edits. The relay path reads
them from `reference_relay`. Direct Sync reads the same signed entries and the same store files,
sealed as its objects, from nginx. Both servers are on loopback with the same added delay, so the
times compare the two readers. They are not times of a real cloud service.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
from types import SimpleNamespace

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.seed import seed  # noqa: E402
from harness import append_step_summary  # noqa: E402
from personal_proof_nodes import ALPHA, FIELDS, Device, Relay, free_port, wait  # noqa: E402
from record_runs import definition, require  # noqa: E402
import v1_records as v1  # noqa: E402

BATCH = 200
AT_ONCE = (1, 4, 16, 64)
PATHS = ("relay", "direct")


class Files:
    """nginx on loopback, serving the exported objects."""

    def __init__(self, root, objects):
        self.port, self.log = free_port(), root / "nginx.log"
        self.url = f"http://127.0.0.1:{self.port}"
        config = root / "nginx.conf"
        config.write_text(
            f"daemon off; pid {root}/nginx.pid; error_log {root}/nginx.err;\n"
            "worker_processes 2; events { worker_connections 1024; }\n"
            f"http {{ access_log {self.log}; keepalive_requests 1000000; sendfile on; tcp_nodelay on;\n"
            f"client_body_temp_path {root}/b; proxy_temp_path {root}/p; fastcgi_temp_path {root}/f;\n"
            f"uwsgi_temp_path {root}/u; scgi_temp_path {root}/s;\n"
            f"server {{ listen 127.0.0.1:{self.port}; root {objects}; }} }}\n")
        self.process = subprocess.Popen(["nginx", "-c", str(config), "-e", f"{root}/nginx.err"])

    def lines(self):
        return self.log.read_text().splitlines() if self.log.exists() else []

    def stop(self):
        self.process.terminate()
        self.process.wait(timeout=30)


def write(device, prefix, count, value_bytes, batch=BATCH):
    for start in range(0, count, batch):
        device.write([
            v1.create_item(ALPHA, {"hash": f"{prefix}-{index}"},
                           {"id": f"{prefix}-{index}", "note": os.urandom(value_bytes // 2).hex()})
            for index in range(start, min(start + batch, count))])


class Bench:
    def __init__(self, args, root):
        self.args, self.root, self.results = args, root, []
        self.relay = Relay(args.relay_bin, root, extra=["--hosted-log-put"])
        self.export = root / "export"
        self.export.mkdir()

    def step(self, *arguments):
        environment = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB")}
        environment.update(LASTDB_ISOLATED_COPY="1", LASTDB_TELEMETRY="off", RUST_MIN_STACK="16777216",
                           LASTDB_RELAY_URL=self.relay.url)
        done = subprocess.run([str(self.args.bench), *map(str, arguments)], capture_output=True, text=True,
                              timeout=3000, check=False, env=environment)
        require(done.returncode == 0, f"{arguments[0]} failed: {done.stderr[-3000:]}")
        return json.loads(done.stdout.strip().splitlines()[-1])

    def home(self, name):
        home = self.root / name
        home.mkdir(mode=0o700)
        shutil.copy(self.writer.node.home / "identity.key", home / "identity.key")
        return home

    def prepare(self):
        """The base and its snapshot on both paths."""
        args = self.args
        os.environ["LASTDB_HOSTED_LOG_PUT"] = "1"
        self.relay.start()
        self.writer = Device("writer", SimpleNamespace(daemon=args.daemon, cli=args.cli, revision=args.revision),
                             self.root, self.relay)
        self.writer.node.environment.update(LASTDB_HOSTED_LOG_PUT="1", LASTDB_COMPARE_PAGE=str(args.page))
        self.writer.init()
        self.writer.start()
        seed(self.writer.node, definition(ALPHA, "Hash", FIELDS, description_prefix="Sync comparison "))
        write(self.writer, "base", args.base, args.value_bytes)
        wait("the base to upload", self.writer.synced_up, 900)
        self.writer.snapshot_now()
        self.writer.stop()
        self.base = self.step("export-base", self.writer.node.home, self.export)
        self.files = Files(self.root, self.export / "objects")

    def tail(self):
        """The edits after the snapshot. They are written offline, so that every upload is full."""
        url, node = self.relay.url, self.writer.node
        node.environment["LASTDB_RELAY_URL"] = "http://127.0.0.1:1"
        self.writer.start()
        write(self.writer, "tail", self.args.tail, self.args.value_bytes)
        self.writer.stop()
        node.environment["LASTDB_RELAY_URL"] = url
        self.writer.start()
        wait("the tail to upload", self.writer.synced_up, 1800)
        self.writer.stop()
        self.log = self.step("export-tail", node.home, self.export, url, self.args.page)
        require(self.log["entries"] == self.args.tail, f"the tail holds {self.log}")

    def delay(self, on):
        if self.args.delay_ms:
            half = f"{self.args.delay_ms / 2}ms"
            subprocess.run(["sudo", "tc", "qdisc", *(
                ["add", "dev", "lo", "root", "netem", "delay", half, "limit", "1000000"]
                if on else ["del", "dev", "lo", "root"])], check=True)

    def measure(self, name, path, *arguments):
        source = self.relay if path == "relay" else self.files
        before = len(source.lines())
        result = self.step(*arguments)
        lines = [line for line in source.lines()[before:] if path != "relay" or " route=" in line]
        result.update(step=name, path=path, requests=len(lines))
        self.results.append(result)
        print(json.dumps(result), flush=True)
        return result

    def fetch(self, name, round_, entries):
        """A new device: snapshot, then the log after it."""
        for path in PATHS if round_ % 2 == 0 else PATHS[::-1]:
            home = self.home(f"{name}-{path}-{round_}")
            url = self.relay.url if path == "relay" else self.files.url
            result = self.measure(name, path, f"restore-{path}", home, url)
            require(result["entries"] == entries, f"{path} read {result['entries']} of {entries} entries")

    def pull(self, round_):
        """A device that holds the snapshot and was away while the tail was written."""
        for path in PATHS if round_ % 2 == 0 else PATHS[::-1]:
            home = self.root / f"pull-{path}-{round_}"
            shutil.copytree(self.root / f"snapshot-{path}-0", home)
            url = (self.relay.url,) if path == "relay" else (self.files.url, self.relay.url)
            result = self.measure("pull", path, f"pull-{path}", home, *url)
            require(result["entries"] == self.args.tail, f"{path} pulled {result['entries']} entries")

    def run(self):
        self.prepare()
        self.delay(True)
        try:
            for round_ in range(self.args.rounds):
                self.fetch("snapshot", round_, 0)
        finally:
            self.delay(False)
        if not self.args.tail:
            return
        self.tail()
        self.delay(True)
        try:
            for round_ in range(self.args.rounds):
                self.fetch("snapshot + log", round_, self.args.tail)
                self.pull(round_)
                for at_once in AT_ONCE:
                    self.measure(f"download only, {at_once} at once", "direct", "download",
                                 self.writer.node.home, self.export, self.files.url, at_once)
        finally:
            self.delay(False)

    def close(self):
        for one in ("files", "relay"):
            if getattr(self, one, None):
                getattr(self, one).stop()
        if getattr(self, "writer", None):
            self.writer.node.close()


def report(bench):
    args, log = bench.args, getattr(bench, "log", None)
    lines = [f"## {args.name}, {args.delay_ms} ms round trip", "",
             f"Base {args.base} records, snapshot {bench.base['files']} files, "
             f"{bench.base['bytes'] / 1e6:.1f} MB. "
             + (f"Log {log['entries']} edits in {log['files']} files, {log['bytes'] / 1e6:.1f} MB. " if log else "")
             + f"{args.rounds} rounds; median (lowest to highest).", "",
             "| Step | Path | Seconds | Edits/s | Snapshot part, s | Requests |", "|---|---|---:|---:|---:|---:|"]
    groups = {}
    for result in bench.results:
        groups.setdefault((result["step"], result["path"]), []).append(result)
    for (step, path), found in groups.items():
        seconds = [one["ms"] / 1000 for one in found]
        middle = statistics.median(seconds)
        entries = found[0].get("entries")
        base = [one["snapshot_ms"] / 1000 for one in found if one.get("snapshot_ms") is not None]
        lines.append(f"| {step} | {path} | {middle:.2f} ({min(seconds):.2f} to {max(seconds):.2f}) | "
                     f"{f'{entries / middle:.0f}' if entries else ''} | "
                     f"{f'{statistics.median(base):.2f}' if base else ''} | {found[0]['requests']} |")
    return "\n".join(lines) + "\n\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "bench", "relay-bin", "output"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    for name in ("revision", "name"):
        parser.add_argument(f"--{name}", required=True)
    for name, default in (("base", 5000), ("tail", 5000), ("page", 90), ("value-bytes", 1024),
                          ("delay-ms", 20), ("rounds", 3)):
        parser.add_argument(f"--{name}", type=int, default=default)
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True)
    bench = Bench(args, root)
    try:
        bench.run()
    finally:
        bench.close()
        (root / "results.json").write_text(json.dumps(
            {"arguments": {k: str(v) for k, v in vars(args).items()}, "base": getattr(bench, "base", None),
             "log": getattr(bench, "log", None), "results": bench.results}, indent=1))
        if bench.results:
            append_step_summary(report(bench))
            print(report(bench))


if __name__ == "__main__":
    main()
