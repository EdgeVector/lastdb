#!/usr/bin/env python3
"""Synchronize all 7 canonical contract snapshots and the socket surface snapshot.

The SDK clients and the Python script contract module are generated from the snapshots at
build time and are not committed, so nothing else is written.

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

PYTHON_WRITERS = (
    ["scripts/lints/api_surface.py", "--write"],
)


def sync_from_run(run_id: str) -> None:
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


def sync_local() -> None:
    for filename, cmd in CRATE_GENERATORS:
        print(f"generating contracts/snapshots/{filename}...")
        out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
        (SNAP_DIR / filename).write_text(out.stdout, encoding="utf-8")


def run_writers() -> None:
    for args in PYTHON_WRITERS:
        print(f"running {' '.join(args)}...")
        subprocess.run([sys.executable, *args], cwd=ROOT, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--from-run", help="CI required GitHub Actions run ID containing contracts-snapshots-<id>")
    mode.add_argument("--local", action="store_true", help="regenerate snapshots via local cargo run")
    args = parser.parse_args()

    if args.from_run:
        sync_from_run(args.from_run)
    else:
        sync_local()
    run_writers()
    print("All 7 contract snapshots are synced.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
