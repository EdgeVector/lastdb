#!/usr/bin/env python3
"""Build the browser build of LastDB: `lastdb.wasm`, its source revision and its checksum.

Linux only, with `clang`, `llvm-ar`, `lld` and the `wasi-libc` package, and the Rust target
`wasm32-wasip1-threads`. CI runs it: `.github/workflows/lastdb-wasm.yml`.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
TARGET = "wasm32-wasip1-threads"
# The stand-ins of `Cargo.toml`, by the package they replace.
PATCHED = ("reqwest", "tracing-appender")


def run(args: list[str], env: dict[str, str] | None = None) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.run(args, check=True, cwd=HERE, env=env)


def output(args: list[str]) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, cwd=HERE).stdout


def packages(lockfile: Path) -> set[tuple[str, str]]:
    """The registry packages a lockfile pins, as (name, version)."""
    found = re.findall(
        r'\[\[package\]\]\nname = "([^"]+)"\nversion = "([^"]+)"\nsource = "registry',
        lockfile.read_text(encoding="utf-8"),
    )
    return set(found)


def patched_version(name: str) -> str:
    manifest = (HERE / "standins" / name / "Cargo.toml").read_text(encoding="utf-8")
    return re.search(r'^version = "([^"]+)"', manifest, re.M).group(1)


def resolve_lockfile() -> None:
    """Start from the root lockfile, so the module is built from the versions a node ships."""
    root, ours = ROOT / "Cargo.lock", HERE / "Cargo.lock"
    shutil.copyfile(root, ours)
    patched = {(name, patched_version(name)) for name in PATCHED}
    missing = patched - packages(root)
    if missing:
        raise SystemExit(f"a stand-in is not the version the root Cargo.lock pins: {sorted(missing)}")
    for name, version in sorted(patched):
        run(["cargo", "update", "-p", f"{name}@{version}"])
    added = sorted(packages(ours) - packages(root))
    if added:
        raise SystemExit(f"these packages are not in the root Cargo.lock: {added}")
    unused = sorted(patched & packages(ours))
    if unused:
        raise SystemExit(f"a stand-in is not in use: {unused}")


def wasi_headers() -> str:
    """The folder of the WASI C headers, which the compression code is built against."""
    listing = output(["dpkg", "-L", "wasi-libc"])
    folders = [str(Path(p).parent) for p in listing.splitlines() if p.endswith("/stdio.h")]
    if not folders:
        raise SystemExit("the wasi-libc package has no stdio.h")
    return min(folders, key=lambda f: ("threads" not in f, "wasip1" not in f, f))


def build_environment() -> dict[str, str]:
    sysroot = output(["rustc", "--print", "sysroot"]).strip()
    # Rust links the start-up object into programs only. A library module needs it too: it sets
    # up the first thread, and it is what exports `_initialize`.
    startup = f"{sysroot}/lib/rustlib/{TARGET}/lib/self-contained/crt1-reactor.o"
    if not os.path.exists(startup):
        raise SystemExit(f"missing {startup}: add the target with rustup")
    flags = [
        # Tokio refuses a multi-thread runtime on wasm without this.
        "--cfg", "tokio_unstable",
        # LastDB needs a deep main stack.
        "-C", "link-arg=-z", "-C", "link-arg=stack-size=8388608",
        "-C", f"link-arg={startup}",
    ]
    env = dict(os.environ)
    env.update({
        "CARGO_ENCODED_RUSTFLAGS": "\x1f".join(flags),
        # A stable compiler hides the `atomics` target feature from `cfg`. Tokio then thinks
        # there are no threads, and a parked worker sleeps through every wake-up. This lets
        # the compiler report the feature to Tokio, and to no other crate.
        "RUSTC_BOOTSTRAP": "tokio",
        "CC_wasm32_wasip1_threads": "clang",
        "AR_wasm32_wasip1_threads": "llvm-ar",
        "CFLAGS_wasm32_wasip1_threads": f"-pthread -isystem {wasi_headers()}",
    })
    return env


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path, help="folder for the three files")
    out = parser.parse_args().out.resolve()
    resolve_lockfile()
    run(["cargo", "build", "--locked", "--release", "--target", TARGET], env=build_environment())
    target = Path(os.environ.get("CARGO_TARGET_DIR") or HERE / "target").resolve()
    built = target / TARGET / "release" / "lastdb_wasm.wasm"
    out.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(built, out / "lastdb.wasm")
    revision = output(["git", "rev-parse", "HEAD"]).strip()
    (out / "REVISION").write_text(revision + "\n", encoding="utf-8")
    sums = "".join(
        f"{hashlib.sha256((out / name).read_bytes()).hexdigest()}  {name}\n"
        for name in ("REVISION", "lastdb.wasm")
    )
    (out / "SHA256SUMS").write_text(sums, encoding="utf-8")
    print(f"lastdb.wasm: {(out / 'lastdb.wasm').stat().st_size} bytes from {revision}")
    print(sums, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
