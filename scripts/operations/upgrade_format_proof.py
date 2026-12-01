#!/usr/bin/env python3
"""Live `lastdb upgrade` refusal and zero-mutation preflight proof across home formats."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from node_updater_host import read_record, require, running_build, say  # noqa: E402

FORMAT_FILE = Path("fold_db/crates/core/src/storage/format.rs")
REGISTRY_FILE = Path("lastdb_node/src/host/owned/registry.rs")
NODE_MARKER = "laststore-pack-node-v1"
IGNORED_TOP_DIRS = frozenset({"upgrade", "logs"})


def bump_source():
    """Edit source constants so the next build targets format 16 and registry format 2."""
    text = FORMAT_FILE.read_text()
    old_fmt = "pub const HOME_FORMAT: u32 = 15;"
    old_bytes = 'pub const RECORD_NODE_BYTES: &[u8] = b"format=15\\nhome=disk-run\\ncas=disk-cas\\n";'
    require(text.count(old_fmt) == 1, f"{FORMAT_FILE}: expected 1 HOME_FORMAT = 15")
    require(text.count(old_bytes) == 1, f"{FORMAT_FILE}: expected 1 RECORD_NODE_BYTES")
    FORMAT_FILE.write_text(
        text.replace(old_fmt, "pub const HOME_FORMAT: u32 = 16;", 1).replace(
            old_bytes,
            'pub const RECORD_NODE_BYTES: &[u8] = b"format=16\\nhome=disk-run\\ncas=disk-cas\\n";',
            1,
        )
    )
    reg_text = REGISTRY_FILE.read_text()
    old_reg = "const FORMAT: u32 = 1;"
    require(reg_text.count(old_reg) == 1, f"{REGISTRY_FILE}: expected 1 const FORMAT = 1")
    REGISTRY_FILE.write_text(reg_text.replace(old_reg, "const FORMAT: u32 = 2;", 1))
    say(f"bumped {FORMAT_FILE} (15 -> 16) and {REGISTRY_FILE} (1 -> 2)")


def snapshot_tree(home: Path) -> dict[str, tuple[str, str]]:
    """Snapshot every entry under `home`, ignoring top-level `upgrade` and `logs`."""
    snap: dict[str, tuple[str, str]] = {}
    for root, dirs, files in os.walk(home, followlinks=False):
        rel_root = Path(root).relative_to(home)
        if rel_root == Path("."):
            dirs[:] = sorted(d for d in dirs if d not in IGNORED_TOP_DIRS)
        else:
            dirs.sort()
        for name in dirs:
            path = Path(root) / name
            rel = path.relative_to(home).as_posix()
            snap[rel] = ("symlink", os.readlink(path)) if path.is_symlink() else ("dir", "")
        for name in sorted(files):
            path = Path(root) / name
            rel = path.relative_to(home).as_posix()
            if path.is_symlink():
                snap[rel] = ("symlink", os.readlink(path))
                continue
            mode = path.lstat().st_mode
            if stat.S_ISSOCK(mode):
                snap[rel] = ("socket", "")
            elif stat.S_ISREG(mode):
                snap[rel] = ("file", hashlib.sha256(path.read_bytes()).hexdigest())
            else:
                snap[rel] = (f"other:{stat.S_IFMT(mode)}", "")
    return snap


def _diff_summary(before: dict[str, tuple[str, str]], after: dict[str, tuple[str, str]]) -> str:
    added = sorted(set(after) - set(before))
    removed = sorted(set(before) - set(after))
    changed = sorted(k for k in set(before) & set(after) if before[k] != after[k])
    return f"added={added[:10]} removed={removed[:10]} changed={changed[:10]}"


def _version_of(folder: Path) -> str:
    done = subprocess.run([str(folder / "lastdbd"), "--version"], capture_output=True, text=True, timeout=30, check=False)
    require(done.returncode == 0, f"{folder}/lastdbd --version failed: {done.stderr}")
    return done.stdout.split()[-1]


def prove_format_guard(host, base: Path, next_format: Path, note: str, results: list[str]):
    """Prove `upgrade --pair` refuses a different format and `lastdbd` does not touch a stopped old home."""
    say("2b. lastdb upgrade --pair to a different home format refuses without mutating the home")
    before = snapshot_tree(host.home)
    before_link = host.link("current")
    base_version = _version_of(base)
    done = host.lastdb(base, "upgrade", "--pair", str(next_format), "--json")
    require(done.returncode == 2, f"upgrade --pair exited {done.returncode}, not 2 (refused)")
    last = host.history()[-1]
    require(
        last["result"] == "refused"
        and last["step"] == "download"
        and "different home format" in last["detail"],
        f"history says {last!r}",
    )
    require(host.link("current") == before_link, f"current changed to {host.link('current')}")
    require(running_build(host.sock) == base_version, "the base build is no longer running")
    require(read_record(host.sock)["note"] == note, "the known record changed after format refusal")
    after = snapshot_tree(host.home)
    require(after == before, f"upgrade --pair mutated the home: {_diff_summary(before, after)}")
    results.append("2b upgrade to a different home format refused at step download (exit 2), home unchanged: ok")

    say("2c. next-format lastdbd refuses a stopped format-15 home with zero disk mutation")
    stopped_home = host.root / "stopped-old-home"
    stopped_home.mkdir(mode=0o700)
    shutil.copy2(host.home / "identity.key", stopped_home / "identity.key")
    shutil.copytree(host.home / "databases", stopped_home / "databases", symlinks=True)
    (stopped_home / "data").mkdir(mode=0o700)
    shutil.copy2(host.home / "data" / NODE_MARKER, stopped_home / "data" / NODE_MARKER)
    (stopped_home / ".shutdown_flush_ready").write_text('{"version":1,"pid":1,"start_ts":1,"flush_ok":true}\n')
    stopped_before = snapshot_tree(stopped_home)
    env = {
        **host.env,
        "LASTDB_HOME": str(stopped_home),
        "LASTDB_ISOLATED_COPY": "1",
        "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1",
        "RUST_MIN_STACK": "16777216",
    }
    proc = subprocess.run(
        [str(next_format / "lastdbd"), "--data-dir", str(stopped_home), "--socket-path", str(host.root / "unused.sock")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    require(proc.returncode != 0, "next-format lastdbd unexpectedly succeeded on an old-format home")
    combined = proc.stdout + proc.stderr
    require(
        "unsupported database registry format" in combined,
        f"next-format lastdbd did not report unsupported registry format: {combined[-500:]}",
    )
    stopped_after = snapshot_tree(stopped_home)
    require(
        stopped_after == stopped_before,
        f"next-format lastdbd mutated stopped old home: {_diff_summary(stopped_before, stopped_after)}",
    )
    results.append("2c next-format lastdbd refused stopped format-15 home with zero mutation: ok")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("bump").set_defaults(run=lambda _a: bump_source())
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
