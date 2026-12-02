#!/usr/bin/env python3
"""Exercise a loopback reference relay whose log lives in a dedicated LastDB node."""

import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import shutil
import stat
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace

sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]

from benchmarks.node import Node  # noqa: E402
from record_runs import definition, held, require  # noqa: E402
from shared_database_proof import Member, SCHEMA, wait  # noqa: E402
from shared_proof_relay import relay_bytes, stream_head  # noqa: E402
from shared_proof_restore import cli, known, write  # noqa: E402


@contextmanager
def relay(binary, directory, socket=None, address="127.0.0.1:0"):
    directory.mkdir(parents=True, exist_ok=True)
    command = [str(binary), "--listen", address, "--data-dir", str(directory / "data")]
    if socket is not None:
        command.extend(["--lastdb-log-socket", str(socket)])
    with (directory / "address").open("w") as stdout, (directory / "relay.log").open("a") as stderr:
        with subprocess.Popen(command, stdout=stdout, stderr=stderr) as process:
            def ready():
                require(process.poll() is None, f"the relay exited, read {stderr.name}")
                return Path(stdout.name).read_text().strip()

            try:
                yield wait("the loopback relay address", ready, seconds=30)
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


def backend(args, directory, owned):
    directory.mkdir()
    node = Node(args.daemon, args.revision, directory)
    owned.callback(node.close)
    node.start()
    schema = definition("relay-spike/LogItem", "HashRange", ["value", "file_sha256"])
    schema.pop("source")
    node.call("/api/apps/declare-schema", {"app_id": "relay-spike", "schema": schema})
    return node


def raw_operations(args, node):
    with relay(args.relay, args.output / "probe-relay") as address:
        subprocess.run([
            str(args.probe), "--relay-url", f"http://{address}",
            "--total-bytes", str(1024 * 1024), "--concurrency", "1",
            "--relay-bin", str(args.relay), "--trim-lastdb-socket", str(node.socket),
            "--work-dir", str(args.output / "probe-work"), "--cleanup", "false",
        ], check=True, timeout=300)
    print("LastDB relay: oversized entry, identical retry, append versus trim, and admission after restart",
          flush=True)


def member(args, owned, name, address):
    info = SimpleNamespace(daemon=args.daemon, cli=args.cli, revision=args.revision, relay_url=f"http://{address}")
    device = Member(name, info, args.output / "members")
    owned.callback(device.node.close)
    device.start()
    return device


def record_matches(device, key, value):
    expected = hashlib.sha256(value.encode()).digest()

    def matches():
        row = device.row(key)
        note = held(row["record"]).get("note") if row is not None else None
        return isinstance(note, str) and hashlib.sha256(note.encode()).digest() == expected

    wait(f"{device.name} to read {key}", matches)


def share_and_snapshot(owner, current, fresh):
    owner.db = owner.act(action="create", name="relay-storage-spike")["database"]["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"])
    schema.pop("source")
    owner.act(action="declare_schema", database=owner.db, schema=schema)
    write(owner, SCHEMA, "before", "before")
    link = owner.act(action="share_link", database=owner.db)["link"]
    for device in (current, fresh):
        device.db = owner.db
        owner.act(action="grant", database=owner.db, grantee=device.key, role="read",
                  until_ms=int(time.time() * 1000) + 600_000)
    current.act(action="accept", link=link)
    record_matches(current, "before", "before")
    large = "a" * 47_000
    write(owner, SCHEMA, "oversized", large)
    record_matches(current, "oversized", large)
    cli(owner, "backup", "snapshot", "--database", owner.db, "--wait")
    cli(owner, "backup", "reclaim", "--database", owner.db, "--wait")
    snapshot = known(owner)
    require(snapshot and snapshot.get("state") == "published", "the publisher must have a published snapshot")
    return link, large, snapshot["snapshot_seq"]


def copy_stopped_state(source, target):
    """Copy a stopped service's files, preserving permissions and omitting Unix sockets."""
    def sockets(directory, names):
        return [name for name in names if stat.S_ISSOCK((Path(directory) / name).lstat().st_mode)]

    shutil.copytree(source, target, symlinks=True, ignore=sockets)


def relay_state(address, owner):
    """Compare signed entries and referenced blob contents without printing them."""
    endpoint = SimpleNamespace(url=f"http://{address}")
    return sorted((label, hashlib.sha256(raw).hexdigest())
                  for label, raw in relay_bytes(endpoint, owner, (owner,), owner.db))


def restore_relay(args, owned, backup_dir):
    directory = args.output / "recovered-relay"
    directory.mkdir()
    node_output = args.output / "recovered-store"
    node_output.mkdir()
    node = Node(args.daemon, args.revision, node_output)
    owned.callback(node.close)
    node.home.rmdir()
    copy_stopped_state(backup_dir / "home", node.home)
    copy_stopped_state(backup_dir / "relay", directory / "data")
    node.start()
    return directory, node


def real_nodes(args, owned):
    source = args.output / "shared-relay"
    source.mkdir()
    tail = "b" * 47_000
    with TemporaryDirectory(prefix="lastdb-relay-recovery-") as scratch:
        backup_dir = Path(scratch)
        with ExitStack() as source_owned:
            node = backend(args, args.output / "shared-store", source_owned)
            with relay(args.relay, source, node.socket) as address:
                owner = member(args, owned, "publisher", address)
                current = member(args, owned, "member-existing", address)
                fresh = member(args, owned, "member-fresh", address)
                link, large, seq = share_and_snapshot(owner, current, fresh)
                current.node.stop()
                endpoint = SimpleNamespace(url=f"http://{address}")
                head = stream_head(endpoint, owner, owner.db)
                write(owner, SCHEMA, "checkpoint-tail", tail)
                wait("the relay to accept a write after the snapshot",
                     lambda: stream_head(endpoint, owner, owner.db) > head)
                owner.node.stop()
                expected = relay_state(address, owner)
                payloads = (path for name in ("blobs", "large-log-items")
                            for path in (source / "data" / name).rglob("*") if path.is_file())
                require(any(path.stat().st_size >= 40 * 1024 for path in payloads),
                        "backup must include a large payload in its blobs or spilled log files")
            node.stop()
            copy_stopped_state(node.home, backup_dir / "home")
            copy_stopped_state(source / "data", backup_dir / "relay")
        shutil.rmtree(source / "data")
        require(not node.root.exists(), "the original LastDB node home must be gone")
        directory, restored = restore_relay(args, owned, backup_dir)
    with relay(args.relay, directory, restored.socket, address):
        require(relay_state(address, owner) == expected,
                "recovered signed entries and blob contents differ from the backup point")
        current.node.start()
        fresh.act(action="accept", link=link)
        record_matches(fresh, "oversized", large)
        snapshot = known(fresh)
        require(snapshot and snapshot.get("snapshot_seq") == seq and snapshot.get("state") == "installed",
                f"the fresh reader did not install snapshot {seq}")
        for device in (current, fresh):
            record_matches(device, "checkpoint-tail", tail)
        owner.node.start()
        write(owner, SCHEMA, "after", "after")
        for device in (current, fresh):
            record_matches(device, "after", "after")
    require(not any((directory / "data" / "logs").iterdir()), "log entries leaked to the filesystem backend")
    print(f"LastDB relay: recovered to fresh directories, restored snapshot {seq} and its backed-up tail, "
          "and delivered a new write", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("daemon", "cli", "relay", "probe", "output"):
        parser.add_argument(f"--{option}", type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument("--revision", required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with ExitStack() as owned:
        raw_operations(args, backend(args, args.output / "probe-store", owned))
    with ExitStack() as owned:
        real_nodes(args, owned)


if __name__ == "__main__":
    main()
