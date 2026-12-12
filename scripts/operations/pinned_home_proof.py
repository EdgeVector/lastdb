#!/usr/bin/env python3
"""Prove two-way encrypted-home compatibility with the pinned 2026-12-11 nightly.

Run only in CI with a fresh synthetic home: `pinned_home_proof.py CANDIDATE_PAIR`.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from node_updater_host import (Fail, Host, KEY, SCHEMA, call, read_record, require, running_build,
                               say, seed_and_write)

FORMAT_MANIFEST = Path(__file__).resolve().parents[2] / "contracts/snapshots/disk-format.manifest.json"
# The pin is the nightly the primary ran when the strict contract landed: its upgrader checks
# owner.sock, the only socket a strict-contract daemon serves.
PIN = {
    "source": "f42f42d8da9cb43b9ddfb25d4a7b84fd3811f90c",
    "tag": "nightly-20261211-f42f42d8d",
    "version": "0.1.0-nightly.20261211.gf42f42d8d",
    "archive": "lastdb-aarch64-apple-darwin.tar.gz",
    "sha256": "53922f7620acee1cde610bdba4bca98e923cef7c2e17e39fd88da1e767390618",
}
PINNED_VERSION = PIN["version"]
SECOND_KEY = "candidate-record"


def read(sock, key):
    reply = call(sock, "/v1/read", {"reads": [{"schema": SCHEMA, "key": {"hash": key}}]})
    records = reply["results"][0]["records"]
    require(len(records) == 1, f"{key} reads as {records!r}")
    return records[0]["record"]["note"]


def write(sock, key, note):
    reply = call(sock, "/v1/write", {"mutations": [{
        "schema": SCHEMA, "op": "create", "key": {"hash": key},
        "record": {"id": key, "note": note},
    }]})
    require(reply.get("written") == 1, f"{key} was not written: {reply!r}")


def pinned_pair(folder):
    require(os.environ.get("GH_TOKEN"), "GH_TOKEN with contents:read is required")
    require(PINNED_VERSION.endswith(".g" + PIN["source"][:9]), "version and source disagree")
    folder.mkdir(parents=True)
    subprocess.run(["gh", "release", "download", PIN["tag"],
                    "--repo", "EdgeVector/lastdb", "--pattern", PIN["archive"],
                    "--dir", str(folder)], check=True, timeout=300)
    os.environ.pop("GH_TOKEN")
    archive = folder / PIN["archive"]
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    require(digest == PIN["sha256"], f"pinned nightly archive checksum mismatch: {digest}")
    with tarfile.open(archive, "r:gz") as bundle:
        names = sorted(member.name for member in bundle.getmembers())
        require(names == ["lastdb", "lastdbd"], f"pinned archive contains {names!r}")
        bundle.extractall(folder, filter="data")
    for name in ("lastdb", "lastdbd"):
        (folder / name).chmod(0o755)
        version = subprocess.run([str(folder / name), "--version"], capture_output=True,
                                 text=True, timeout=30, check=True).stdout.strip().split()[-1]
        require(version == PINNED_VERSION, f"pinned {name} version is {version}")
    return folder


def inspect(candidate, pinned):
    def query(pair, flag):
        return subprocess.check_output([str(pair / "lastdbd"), flag], timeout=30)

    versions = json.loads(FORMAT_MANIFEST.read_bytes())["versions"]
    marker = bytes.fromhex(versions["record_node_bytes"]["hex"])
    require(query(pinned, "--accepted-home-format") == marker,
            "pinned nightly marker differs from the canonical disk format")
    require(query(candidate, "--accepted-home-format") == marker,
            "candidate marker differs from the canonical disk format")
    return query(candidate, "--version").decode().split()[-1]


def run(candidate):
    require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product proof in CI")
    require((candidate / "lastdb").is_file() and (candidate / "lastdbd").is_file(),
            f"candidate pair is incomplete: {candidate}")
    with tempfile.TemporaryDirectory(prefix="pinned-home-") as tmp:
        pinned = pinned_pair(Path(tmp) / "pinned")
        candidate_version = inspect(candidate, pinned)
        require(candidate_version != PINNED_VERSION, "expected a distinct build")
        host = Host()
        host.env["LASTDB_APPS_ROOT"] = str(host.root / "apps")
        try:
            host.prepare()
            say(f"1. install pinned writer {PINNED_VERSION} on a fresh synthetic home")
            done = host.lastdb(pinned, "service", "install", "--json")
            require(done.returncode == 0, f"pinned service install exited {done.returncode}")
            host.locate_socket(pinned)
            require(running_build(host.sock) == PINNED_VERSION, "wrong initial build")
            host.set_soak(5)
            first, second = os.urandom(16).hex(), os.urandom(16).hex()
            seed_and_write(host.sock, first)
            require(read_record(host.sock)["note"] == first, "pinned record did not read back")

            say("2. upgrade to candidate and read the pinned record")
            done = host.lastdb(pinned, "upgrade", "--pair", str(candidate), "--json")
            require(done.returncode == 0, f"upgrade to candidate exited {done.returncode}")
            host.locate_socket(candidate)
            require(running_build(host.sock) == candidate_version, "candidate did not take over")
            require(read(host.sock, KEY) == first, "candidate could not decrypt the pinned record")
            write(host.sock, SECOND_KEY, second)
            require(read(host.sock, SECOND_KEY) == second, "candidate record did not read back")

            say("3. upgrade back to pinned nightly and read both records")
            # The pinned build's own upgrader makes the move: a build may predate
            # `lastdb upgrade step`, and each build checks only its own daemon.
            done = host.lastdb(pinned, "upgrade", "--rollback", "--json")
            require(done.returncode == 0, f"upgrade back to pinned exited {done.returncode}")
            host.locate_socket(pinned)
            require(running_build(host.sock) == PINNED_VERSION, "pinned nightly did not take over the home")
            require(read(host.sock, KEY) == first, "pinned nightly lost its original record")
            require(read(host.sock, SECOND_KEY) == second, "pinned nightly could not decrypt candidate record")
            result = f"Encrypted default home passed both ways between {PINNED_VERSION} and {candidate_version}."
        except BaseException:
            host.diagnostics()
            raise
        finally:
            host.cleanup()
        say(result)
        if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(summary, "a") as stream:
                print(result, file=stream)


if __name__ == "__main__":
    try:
        require(len(sys.argv) == 2, "usage: pinned_home_proof.py CANDIDATE_PAIR")
        run(Path(sys.argv[1]).resolve())
    except Fail as error:
        print(f"pinned_home_proof: FAILED: {error}", file=sys.stderr)
        sys.exit(1)
