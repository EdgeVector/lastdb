#!/usr/bin/env python3
"""Live `lastdb upgrade` refusal and zero-mutation preflight proof across home formats."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from node_updater_host import read_record, require, running_build, say  # noqa: E402

VERSIONS_FILE = Path("contracts/disk_format/src/versions.rs")
IGNORED_TOP_DIRS = frozenset({"upgrade", "logs"})


def bump_source():
    """Edit source constants so the next build has the next home format, with a minimum reader
    format raised to it (a change an older build would misread), and the next registry format."""
    text = VERSIONS_FILE.read_text()
    # A reader can support earlier homes. Use the next writer for both
    # bounds so the new build actually requires an incompatible home.
    writers = re.findall(r"\bHOME_FORMAT:\s*u32\s*=\s*(\d+);", text)
    require(len(writers) == 1, f"{VERSIONS_FILE}: expected one home writer")
    next_format = int(writers[0]) + 1
    for name in ("HOME_FORMAT", "HOME_MIN_READER"):
        text, count = re.subn(
            rf"(\b{name}:\s*u32\s*=\s*)(\d+);",
            lambda m: f"{m.group(1)}{next_format};",
            text,
        )
        require(count == 1, f"{VERSIONS_FILE}: expected 1 {name}: u32 = <n>;")
    text, bytes_n = re.subn(
        r'(HOME_FORMAT_BYTES:\s*&\[u8\]\s*=\s*b"writer=)(\d+)(\\nmin_reader=)(\d+)(\\n")',
        lambda m: f"{m.group(1)}{next_format}{m.group(3)}{next_format}{m.group(5)}",
        text,
    )
    require(bytes_n == 1, f"{VERSIONS_FILE}: expected 1 HOME_FORMAT_BYTES writer=<n>\\nmin_reader=<n>\\n")
    text, accepted_n = re.subn(
        r'(ACCEPTED_HOME_FORMAT_BYTES:\s*&\[u8\]\s*=\s*b"format=)(\d+)(\\n")',
        lambda m: f"{m.group(1)}{int(m.group(2)) + 1}{m.group(3)}",
        text,
    )
    require(accepted_n == 1, f"{VERSIONS_FILE}: expected 1 ACCEPTED_HOME_FORMAT_BYTES format=<n>\\n")
    text, reg_n = re.subn(
        r"(REGISTRY_FORMAT:\s*u32\s*=\s*)(\d+);",
        lambda m: f"{m.group(1)}{int(m.group(2)) + 1};",
        text,
    )
    require(reg_n == 1, f"{VERSIONS_FILE}: expected 1 REGISTRY_FORMAT: u32 = <n>;")
    VERSIONS_FILE.write_text(text)
    say(f"bumped {VERSIONS_FILE} to next home and registry formats")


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


def _store_markers(home: Path) -> list[Path]:
    return sorted((home / "databases").glob("*/data/home-format"))


def prove_format_guard(host, base: Path, lower: Path, next_format: Path, note: str, results: list[str]):
    """Prove `upgrade --pair` refuses a build below the home's minimum reader format, and
    `lastdbd` of the next format does not touch a stopped old home."""
    say("2b. lastdb upgrade --pair to a build below the home's minimum reader format refuses without mutating the home")
    markers = _store_markers(host.home)
    require(markers, "the home has no home marker")
    saved = {path: path.read_bytes() for path in markers}
    accepted = subprocess.run([str(lower / "lastdbd"), "--accepted-home-format"], capture_output=True,
                              timeout=30, check=True).stdout
    found = re.fullmatch(rb"format=([1-9][0-9]*)\n(?:min_reader=[1-9][0-9]*\n)?", accepted)
    require(found is not None, f"--accepted-home-format printed {accepted!r}")
    raised = int(found[1]) + 1
    # What a build of the next format writes after a change an older build would misread.
    for path in markers:
        path.write_bytes(f"writer={raised}\nmin_reader={raised}\n".encode())
    try:
        before = snapshot_tree(host.home)
        before_link = host.link("current")
        base_version = _version_of(base)
        done = host.lastdb(base, "upgrade", "--pair", str(lower), "--json")
        require(done.returncode == 6, f"upgrade --pair exited {done.returncode}, not 6 (refused)")
        last = host.history()[-1]
        require(
            last["result"] == "refused"
            and last["step"] == "download"
            and f"needs home format {raised} or newer" in last["detail"],
            f"history says {last!r}",
        )
        require(host.link("current") == before_link, f"current changed to {host.link('current')}")
        require(running_build(host.sock) == base_version, "the base build is no longer running")
        require(read_record(host.sock)["note"] == note, "the known record changed after format refusal")
        after = snapshot_tree(host.home)
        require(after == before, f"upgrade --pair mutated the home: {_diff_summary(before, after)}")
    finally:
        for path, data in saved.items():
            path.write_bytes(data)
    require(all(path.read_bytes() == data for path, data in saved.items()), "the home markers were not put back")
    results.append(f"2b upgrade to a format-{raised - 1} build of a home whose minimum reader format is {raised} "
                   "refused at step download (exit 6), home unchanged: ok")

    say("2c. next-format lastdbd refuses a stopped previous-format home with zero disk mutation")
    stopped_home = host.root / "stopped-old-home"
    stopped_home.mkdir(mode=0o700)
    shutil.copy2(host.home / "identity.key", stopped_home / "identity.key")
    shutil.copytree(host.home / "databases", stopped_home / "databases", symlinks=True)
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
    # A raised HOME_MIN_READER refuses before the marker is raised (and before the registry
    # format check). A registry-only bump still reports the registry. Either leaves the home
    # bytes unchanged.
    require(
        "lastdb home" in combined or "unsupported database registry format" in combined,
        f"next-format lastdbd did not refuse the old home: {combined[-500:]}",
    )
    stopped_after = snapshot_tree(stopped_home)
    require(
        stopped_after == stopped_before,
        f"next-format lastdbd mutated stopped old home: {_diff_summary(stopped_before, stopped_after)}",
    )
    results.append("2c next-format lastdbd refused stopped previous-format home with zero mutation: ok")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("bump").set_defaults(run=lambda _a: bump_source())
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
