#!/usr/bin/env python3
"""CLI proof for the plain error and help text of the built `lastdb` binary.

Builds nothing. Runs `--bin` against an unreachable registry index, a bad
`--data-dir`, an unknown subcommand and `--help`, and asserts the new text.
It needs no network except a failing DNS lookup, and it never touches a real home.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from lastdb_contract import SIGNED_OBJECTS  # noqa: E402

ADVICE = "Check your network connection, then retry."


def run(bin_path: Path, home: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB_")}
    env["LASTDB_HOME"] = str(home)
    env["LASTDB_TELEMETRY"] = "off"
    done = subprocess.run([str(bin_path), *args], text=True, capture_output=True, env=env, timeout=120,
                          stdin=subprocess.DEVNULL)
    print(f"$ lastdb {' '.join(args)}\n  exit {done.returncode}\n  stderr: {done.stderr.strip()[:400]}")
    return done


def require(ok: bool, message: str) -> None:
    if not ok:
        raise SystemExit(f"FAIL: {message}")


def check_network(bin_path: Path, home: Path) -> None:
    cases = [
        ("lastdb-proof.invalid", "DNS lookup failed"),
        ("127.0.0.1:9", "connection refused"),
    ]
    lists = SIGNED_OBJECTS["registrySignedReleaseList"][0]
    for host, cause in cases:
        index = f"https://{host}{lists}"
        done = run(bin_path, home, ["app", "list", "no-such-app", "--index", index])
        err = done.stderr
        require(done.returncode != 0, f"app list against {host} should fail")
        require(host.split(":")[0] in err, f"error names the host {host}")
        require(cause in err, f"error names the cause '{cause}' for {host}")
        require(ADVICE in err, f"error gives the next step for {host}")
        require("error sending request" not in err, f"raw reqwest text is gone for {host}")
        require(lists not in err, f"long index URL is not repeated for {host}")


def check_data_dir(bin_path: Path, home: Path, scratch: Path) -> None:
    a_file = scratch / "not-a-dir"
    a_file.write_text("x")
    # `lastdb read` takes a contract ReadRequest from an absolute path. The data-dir check runs first.
    request = scratch / "read-request.json"
    request.write_text(json.dumps({"reads": [{"kind": "key", "schema": "any", "key": {"hash": "any"}}]}))
    for args in (["status"], ["read", str(request)], ["db", "list"]):
        done = run(bin_path, home, ["--data-dir", str(a_file), *args])
        require(done.returncode == 1, f"{args[0]} with a file as --data-dir exits 1")
        require("is a file, not a directory" in done.stderr, f"{args[0]}: plain data-dir message")
        require("Not a directory" not in done.stderr, f"{args[0]}: no socket error")
    missing = scratch / "does-not-exist"
    done = run(bin_path, home, ["--data-dir", str(missing), "read", str(request)])
    require(done.returncode == 1, "read with a missing --data-dir exits 1")
    require("does not exist" in done.stderr, "missing data dir is named plainly")
    require("~/.lastdb" in done.stderr, "missing data dir suggests the right path")


def check_unknown_subcommand(bin_path: Path, home: Path) -> None:
    done = run(bin_path, home, ["cloud", "bogus-subcommand"])
    require(done.returncode == 2, "unknown cloud subcommand exits 2")
    require("Valid subcommands:" in done.stderr, "unknown subcommand lists the valid ones")
    require("connect" in done.stderr and "payment" in done.stderr, "list includes connect and payment")


def check_help(bin_path: Path, home: Path) -> None:
    for args in (["--help"], ["cloud", "--help"], ["app", "--help"], ["admin", "--help"], ["db", "--help"]):
        done = run(bin_path, home, args)
        require(done.returncode == 0, f"{' '.join(args)} exits 0")
        in_commands = False
        for line in done.stdout.splitlines():
            if line.startswith("Commands:"):
                in_commands = True
                continue
            if in_commands and not line.strip():
                break
            if in_commands:
                m = re.match(r"^  (\S+)(?:\s{2,}(.*))?$", line)
                require(m is not None, f"unparsed help line: {line!r}")
                name, about = m.group(1), (m.group(2) or "").strip()
                if name == "help":
                    continue
                require(bool(about), f"`lastdb {' '.join(args[:-1])}` lists '{name}' with no description")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/debug/lastdb"))
    args = parser.parse_args()
    bin_path = args.bin.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="ldb-cli-errors-") as tmp:
        scratch = Path(tmp)
        home = scratch / "home"
        home.mkdir()
        check_network(bin_path, home)
        check_data_dir(bin_path, home, scratch)
        check_unknown_subcommand(bin_path, home)
        check_help(bin_path, home)
    print("cli errors proof: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
