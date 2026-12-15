#!/usr/bin/env python3
"""Synchronize the canonical contract snapshots and SDK release versions.

An app or owner contract change prepares new package versions and lock entries.
The generated clients stay out of Git.

Usage:
  # Recommended (no local Cargo build, follows CLAUDE.md): download from a CI run
  python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>

  # Or regenerate locally when Rust builds are explicitly desired
  python3 scripts/ci/sync_contracts.py --local
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from sdk_release import sync_release

ROOT = Path(__file__).resolve().parents[2]
SNAP_DIR = ROOT / "contracts" / "snapshots"

CRATE_GENERATORS = (
    ("lastdb-cloud-relay.openapi.json", ["cargo", "run", "--locked", "--quiet", "-p", "relay_protocol", "--features", "schema", "--bin", "relay-protocol-openapi"]),
    ("lastdb-app-api.openapi.json", ["cargo", "run", "--locked", "--quiet", "-p", "lastdb_api_openapi", "--features", "schema", "--bin", "lastdb-api-openapi"]),
    ("lastdb-owner-api.openapi.json", ["cargo", "run", "--locked", "--quiet", "-p", "lastdb_api_openapi", "--features", "schema", "--bin", "lastdb-api-openapi", "--", "--owner"]),
    ("disk-format.manifest.json", ["cargo", "run", "--locked", "--quiet", "-p", "disk_format", "--features", "schema", "--bin", "disk-format-manifest"]),
    ("lastdb-cloud.openapi.json", ["cargo", "run", "--locked", "--quiet", "-p", "lastdb_cloud_api", "--features", "schema", "--bin", "lastdb-cloud-openapi"]),
    ("schema-ids.json", ["cargo", "run", "--locked", "--quiet", "-p", "schema_types", "--bin", "schema-id-examples"]),
)

# The frozen command list of the build. It is not a snapshot file of its own: the surface
# writer puts it into `lastdb-api-surface.json` as `cli`.
CLI_LIST = "lastdb-cli.json"
CLI_GENERATOR = ["cargo", "run", "--locked", "--quiet", "-p", "lastdb_node", "--bin", "lastdb", "--", "__frozen-commands"]


def sync_from_run(run_id: str) -> str:
    """Copy the snapshots of the run; return its frozen command list."""
    artifact = f"contracts-snapshots-{run_id}"
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        subprocess.run(
            ["gh", "run", "download", run_id, "-n", artifact, "-D", str(tmp_dir)],
            cwd=ROOT,
            check=True,
        )
        for filename, _ in CRATE_GENERATORS:
            src = tmp_dir / filename
            if not src.is_file():
                raise RuntimeError(f"artifact {artifact} did not contain {filename}")
            shutil.copyfile(src, SNAP_DIR / filename)
            print(f"synced contracts/snapshots/{filename} from {artifact}")
        cli = tmp_dir / CLI_LIST
        if not cli.is_file():
            raise RuntimeError(f"artifact {artifact} did not contain {CLI_LIST}")
        return cli.read_text(encoding="utf-8")


def sync_local() -> str:
    for filename, cmd in CRATE_GENERATORS:
        print(f"generating contracts/snapshots/{filename}...")
        out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
        (SNAP_DIR / filename).write_text(out.stdout, encoding="utf-8")
    print("reading the frozen command list of this build...")
    return subprocess.run(CLI_GENERATOR, cwd=ROOT, capture_output=True, text=True, check=True).stdout


def write_surface(cli_list: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        cli = Path(tmp) / CLI_LIST
        cli.write_text(cli_list, encoding="utf-8")
        args = ["scripts/lints/api_surface.py", "--write", "--cli", str(cli)]
        print(f"running {' '.join(args)}...")
        subprocess.run([sys.executable, *args], cwd=ROOT, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--from-run", help="CI required GitHub Actions run ID containing contracts-snapshots-<id>")
    mode.add_argument("--local", action="store_true", help="regenerate snapshots via local cargo run")
    mode.add_argument("--sdk-only", action="store_true", help="prepare versions from current sources and snapshots")
    parser.add_argument("--base", default="origin/main", help="base to compare for the SDK release (default: origin/main)")
    args = parser.parse_args()

    if not args.sdk_only:
        cli_list = sync_from_run(args.from_run) if args.from_run else sync_local()
        write_surface(cli_list)
        print("All 7 contract snapshots are synced.")
    sync_release(args.base, write=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
