#!/usr/bin/env python3
"""Run the installed apps proof on the packaged stable candidate.

One definition: scripts/operations/installed_apps_proof.py, the proof that
ci-required runs on every pull request. Here it runs on the shipped bundle,
for every app in the PROD registry lists of one channel.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "operations"))
import installed_apps_proof as proof  # noqa: E402
from nightly_package import document, validate_bundle  # noqa: E402
from nightly_probe import OwnedNode, unpack  # noqa: E402
from stable_plan import TARGET, load  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for flag in ("--plan", "--bundles", "--output"):
        parser.add_argument(flag, type=Path, required=True)
    parser.add_argument("--channel", required=True)
    args = parser.parse_args()
    plan = load(args.plan)
    validate_bundle(args.bundles, TARGET, plan)
    manifest = document(args.bundles / f"lastdb-{TARGET}.manifest.json")
    args.output.mkdir(parents=True)
    # The baseline names the apps of the `next` lists. Another channel has no baseline.
    baseline = json.loads(proof.BASELINE.read_text())["covered"] if args.channel == "next" else {}
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), args.output, plan["version"])
    try:
        unpack(args.bundles / f"lastdb-{TARGET}.tar.gz", manifest, node.binaries, plan["version"], plan["source"])
        node.start()
        home = proof.Home(node, node.binaries / "lastdb", args.output)
        try:
            failures = proof.run(home, args.channel, baseline)
        finally:
            home.scrub_output()
    finally:
        node.close()
    if failures:
        raise SystemExit(f"{len(failures)} failures: the listed {args.channel} apps do not all work on this bundle")
    print(f"Installed apps proof passed on the stable candidate ({args.channel})", flush=True)


if __name__ == "__main__":
    main()
