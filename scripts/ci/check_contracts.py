#!/usr/bin/env python3
"""CI check that the committed contract documents are current.

The documents under `contracts/snapshots/` are build inputs: the SDK clients, the Python
script contract module and the home format proofs read them. This check keeps them equal to
what the crates generate. It does not hold a contract to its earlier shape: the version
rules, the frozen command rule and the closed-record audit were
removed on 2026-12-14 for the clean-slate protocol.

1. Every crate-generated file under `contracts/snapshots/` equals the crate output byte for
   byte, and the directory holds no other file. Refresh a stale file with
   `python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>`.
2. The socket surface snapshot is current, with the command list of this build
   (`scripts/lints/api_surface.py`).
3. The disk format manifest holds every stored type and constant of `contracts/disk_format`
   (`scripts/lints/disk_manifest.py`).
4. The home rule, which protects an installed home: when the disk format manifest or the
   schema ids differ from the base commit, `HOME_FORMAT` is higher than at the base.
   `lastdb upgrade` refuses a build of another home format and leaves the home unchanged,
   so a changed stored shape never reaches a home through an upgrade.
5. Changes to either SDK contract require fresh packages for both clients and their Rust types.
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


def git_show(base: str, rel_path: str) -> str | None:
    shown = subprocess.run(["git", "show", f"{base}:{rel_path}"], capture_output=True, text=True, check=False)
    return shown.stdout if shown.returncode == 0 else None


def home_format(text: str | None) -> int | None:
    match = HOME_FORMAT_RE.search(text or "")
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
    """A changed stored shape needs a higher HOME_FORMAT than the base commit has."""
    changed = [
        name for name in HOME_FILES
        if git_show(base, f"contracts/snapshots/{name}")
        != ((SNAP_DIR / name).read_text(encoding="utf-8") if (SNAP_DIR / name).is_file() else None)
    ]
    if not changed:
        print("home rule: the disk format manifest and the schema ids are unchanged")
        return True
    before = home_format(git_show(base, HOME_VERSIONS))
    path = Path(HOME_VERSIONS)
    now = home_format(path.read_text(encoding="utf-8") if path.is_file() else None)
    if before is None:
        print(f"home rule: {base} has no HOME_FORMAT; first baseline")
        return True
    if now is None or now <= before:
        print(
            f"::error::{', '.join(changed)} changed but HOME_FORMAT is {now} (base {before}). "
            f"Raise HOME_FORMAT in {HOME_VERSIONS}: `lastdb upgrade` then refuses this build on an "
            "installed home and leaves the home unchanged."
        )
        return False
    print(f"home rule: {', '.join(changed)} changed and HOME_FORMAT rose {before} -> {now}")
    return True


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
    return 0 if orphans_ok and matched and home_ok and surface_ok and disk_ok else 1


if __name__ == "__main__":
    sys.exit(main())
