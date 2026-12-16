#!/usr/bin/env python3
"""CI check that the committed contract documents are current.

The documents under `contracts/snapshots/` are build inputs: the SDK clients, the Python
script contract module and the home format proofs read them. This check keeps them equal to
what the crates generate. The freeze gate also compares accepted shapes with
the original baseline and the immediate base of the change.

1. Every crate-generated file under `contracts/snapshots/` equals the crate output byte for
   byte, and the directory holds no other file. Refresh a stale file with
   `python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>`.
2. The socket surface snapshot is current, with the command list of this build
   (`scripts/lints/api_surface.py`).
3. The disk format manifest holds every stored type and constant of `contracts/disk_format`
   (`scripts/lints/disk_manifest.py`).
4. The home rule, which protects an installed home. The home marker states a writer format
   (`HOME_FORMAT`) and a minimum reader format (`HOME_MIN_READER`); a build opens a home when
   its `HOME_FORMAT` is at least the home's minimum reader format.
   - When the disk format manifest or the schema ids differ from the base commit, `HOME_FORMAT`
     is higher than at the base. A stored addition that an older build reads correctly raises
     only `HOME_FORMAT`: the home is not moved, and a rollback to the older build still opens it.
   - `HOME_MIN_READER` rises only for a change an older build would misread (or could not keep
     correct when it writes). Each value it takes is declared in `versions.rs` with a line
     `// min_reader <n>: <reason>`, and it rises only together with `HOME_FORMAT`.
   - Neither number goes down.
5. Changes to either SDK contract require fresh packages for both clients and their Rust types.
6. Published operations, CLI bindings, stored formats and signing inputs stay compatible.
"""

from __future__ import annotations

import argparse
import difflib
import re
import subprocess
import sys
from pathlib import Path

from sdk_release import sync_release

SNAP_DIR = Path("contracts/snapshots")
SURFACE_SNAPSHOT = "lastdb-api-surface.json"
CRATE_SNAPSHOTS = (
    ("lastdb-cloud-relay.openapi.json",
     "cargo run -p relay_protocol --features schema --bin relay-protocol-openapi"),
    ("lastdb-app-api.openapi.json",
     "cargo run -p lastdb_api_openapi --features schema --bin lastdb-api-openapi"),
    ("lastdb-owner-api.openapi.json",
     "cargo run -p lastdb_api_openapi --features schema --bin lastdb-api-openapi -- --owner"),
    ("disk-format.manifest.json",
     "cargo run -p disk_format --features schema --bin disk-format-manifest"),
    ("lastdb-cloud.openapi.json",
     "cargo run -p lastdb_cloud_api --features schema --bin lastdb-cloud-openapi"),
    ("schema-ids.json", "cargo run -p schema_types --bin schema-id-examples"),
)
# The command list of this build, from `lastdb __frozen-commands`. It is committed as `cli`
# of the socket surface, not as a file of its own.
CLI_LIST = "lastdb-cli.json"
SNAPSHOT_FILES = tuple(name for name, _ in CRATE_SNAPSHOTS) + (SURFACE_SNAPSHOT,)
HOME_FILES = ("disk-format.manifest.json", "schema-ids.json")
HOME_VERSIONS = "contracts/disk_format/src/versions.rs"
HOME_FORMAT_RE = re.compile(r"pub const HOME_FORMAT: u32 = ([0-9]+);")
HOME_MIN_READER_RE = re.compile(r"pub const HOME_MIN_READER: u32 = ([0-9]+);")


def git_show(base: str, rel_path: str) -> str | None:
    shown = subprocess.run(["git", "show", f"{base}:{rel_path}"], capture_output=True, text=True, check=False)
    return shown.stdout if shown.returncode == 0 else None


def home_format(text: str | None, pattern: re.Pattern[str] = HOME_FORMAT_RE) -> int | None:
    match = pattern.search(text or "")
    return int(match[1]) if match else None


def has_base_commit(base: str) -> bool:
    """False for an empty or all-zero base; raises when a named base is not in history."""
    if not base or set(base) == {"0"}:
        return False
    probe = subprocess.run(["git", "cat-file", "-e", f"{base}^{{commit}}"], capture_output=True, check=False)
    if probe.returncode != 0:
        raise RuntimeError(f"base commit {base!r} is not in git history (fetch-depth must include it)")
    return True


def check_orphan_snapshots() -> bool:
    actual = {p.name for p in SNAP_DIR.iterdir()} if SNAP_DIR.is_dir() else set()
    orphans = sorted(actual - set(SNAPSHOT_FILES))
    if orphans:
        print(f"::error::Unexpected entry in contracts/snapshots/: {', '.join(orphans)}")
        return False
    return True


def check_snapshot_equality(generated_dir: Path) -> bool:
    ok = True
    for filename, regen_cmd in CRATE_SNAPSHOTS:
        committed_path = SNAP_DIR / filename
        generated_path = generated_dir / filename
        if not generated_path.is_file():
            print(f"::error::Missing generated contract snapshot: {generated_path}")
            ok = False
            continue
        committed = committed_path.read_text(encoding="utf-8") if committed_path.is_file() else ""
        generated = generated_path.read_text(encoding="utf-8")
        if committed == generated:
            print(f"snapshot match: contracts/snapshots/{filename}")
            continue
        ok = False
        diff = list(difflib.unified_diff(
            committed.splitlines(), generated.splitlines(),
            fromfile=f"contracts/snapshots/{filename}", tofile=str(generated_path), lineterm="",
        ))
        print("\n".join(diff[:120]))
        if len(diff) > 120:
            print(f"... ({len(diff) - 120} more diff lines truncated)")
        print(
            f"::error::contracts/snapshots/{filename} does not match crate output. "
            f"Run: python3 scripts/ci/sync_contracts.py --from-run <run_id> (or `{regen_cmd}`)."
        )
    return ok


def check_home_rule(base: str) -> bool:
    """A changed stored shape needs a higher HOME_FORMAT; a higher HOME_MIN_READER needs a reason."""
    base_text = git_show(base, HOME_VERSIONS)
    path = Path(HOME_VERSIONS)
    text = path.read_text(encoding="utf-8") if path.is_file() else None
    before, now = home_format(base_text), home_format(text)
    reader_before = home_format(base_text, HOME_MIN_READER_RE)
    reader_now = home_format(text, HOME_MIN_READER_RE)
    if now is None or reader_now is None:
        print(f"::error::{HOME_VERSIONS} has no HOME_FORMAT or no HOME_MIN_READER")
        return False
    ok = True
    if reader_now > now:
        print(f"::error::HOME_MIN_READER {reader_now} is above HOME_FORMAT {now}")
        ok = False
    if not re.search(rf"^\s*//\s*min_reader {reader_now}: \S", text, re.MULTILINE):
        print(
            f"::error::HOME_MIN_READER is {reader_now} but {HOME_VERSIONS} declares no reason for it. "
            f"Add a line `// min_reader {reader_now}: <the change an older build would misread>`."
        )
        ok = False
    if before is None:
        print(f"home rule: {base} has no HOME_FORMAT; first baseline")
        return ok
    if now < before or (reader_before is not None and reader_now < reader_before):
        print(f"::error::the home format went down: HOME_FORMAT {before} -> {now}, "
              f"HOME_MIN_READER {reader_before} -> {reader_now}")
        return False
    if reader_before is not None and reader_now > reader_before:
        if now <= before:
            print(f"::error::HOME_MIN_READER rose {reader_before} -> {reader_now} but HOME_FORMAT stayed {now}")
            ok = False
        else:
            print(f"home rule: HOME_MIN_READER rose {reader_before} -> {reader_now}: a home moves to this build "
                  "and an older build no longer opens it")
    changed = [
        name for name in HOME_FILES
        if git_show(base, f"contracts/snapshots/{name}")
        != ((SNAP_DIR / name).read_text(encoding="utf-8") if (SNAP_DIR / name).is_file() else None)
    ]
    if not changed:
        print("home rule: the disk format manifest and the schema ids are unchanged")
        return ok
    if now <= before:
        print(
            f"::error::{', '.join(changed)} changed but HOME_FORMAT is {now} (base {before}). "
            f"Raise HOME_FORMAT in {HOME_VERSIONS}. A stored addition that an older build reads "
            "correctly raises HOME_FORMAT only; raise HOME_MIN_READER too, with a declared reason, "
            "only when an older build would misread the change."
        )
        return False
    print(f"home rule: {', '.join(changed)} changed and HOME_FORMAT rose {before} -> {now}")
    return ok


def run_gate(cmd: list[str], name: str) -> bool:
    print(f"\n=== {name} ===", flush=True)
    return subprocess.run(cmd, check=False).returncode == 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit SHA (PR base or push before SHA)")
    parser.add_argument("--generated-dir", required=True, type=Path, help="directory with generated snapshots")
    args = parser.parse_args()

    try:
        has_base = has_base_commit(args.base)
    except RuntimeError as exc:
        print(f"::error::contracts: {exc}")
        return 1
    if not has_base:
        print("::error::contracts: no base commit. The home rule compares with a base; "
              "pass the commit this change is built on (the workflow uses the parent commit).")
        return 1

    orphans_ok = check_orphan_snapshots()
    print("\n=== Generated documents are current ===", flush=True)
    matched = check_snapshot_equality(args.generated_dir)
    print("\n=== Home rule ===", flush=True)
    home_ok = check_home_rule(args.base)
    freeze_ok = run_gate(
        [sys.executable, "scripts/ci/contract_freeze.py", "--base", args.base],
        "Additive contract compatibility",
    )
    try:
        sync_release(args.base, write=False)
    except (KeyError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"::error::SDK release: {exc}")
        return 1
    surface_ok = run_gate(
        [sys.executable, "scripts/lints/api_surface.py", "--check", "--cli", str(args.generated_dir / CLI_LIST)],
        "Socket surface and command list are current",
    )
    disk_ok = run_gate(
        [sys.executable, "scripts/lints/disk_manifest.py", "--manifest",
         str(args.generated_dir / "disk-format.manifest.json")],
        "Disk format manifest holds every stored type",
    )
    return 0 if all((orphans_ok, matched, home_ok, freeze_ok, surface_ok, disk_ok)) else 1


if __name__ == "__main__":
    sys.exit(main())
