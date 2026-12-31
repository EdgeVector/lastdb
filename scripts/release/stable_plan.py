#!/usr/bin/env python3
"""Freeze, gate, and smoke test a stable LastDB release.

Exact-source gates wait on log-sync-proofs-complete. Deployed LastDB Cloud proofs
retry bare 5xx on presigned store GETs (see personal_proof_segments.store_download).
"""

from __future__ import annotations

import argparse
import base64
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

from nightly_package import TARGETS, write_json
from nightly_gates import RELEASE_GATE_WAIT_SECONDS, choose_source, wait_gates
from nightly_plan import _capture
from stable_tap import TAP, api

# The one shipped target (the Homebrew formula). The smoke test runs
# this bundle, so the tested bytes are the bytes Homebrew installs.
TARGET = "aarch64-apple-darwin"


def plan_build_targets(plan):
    """Native targets this stable run planned to build.

    A missing `targets` field is the pre-Linux-preview contract: Homebrew only.
    New plans freeze the full TARGETS set so recovery requires those builds.
    """
    targets = plan.get("targets")
    if targets is None:
        return (TARGET,)
    if (type(targets) is not list or not targets
            or len(set(targets)) != len(targets)
            or any(type(item) is not str or item not in TARGETS for item in targets)
            or TARGET not in targets):
        raise ValueError("Invalid stable plan targets")
    return tuple(targets)


def load(path):
    result = json.loads(Path(path).read_text())
    if (result.get("repository") != "EdgeVector/lastdb"
            or not re.fullmatch(r"[0-9a-f]{40}", result.get("source", ""))
            or not re.fullmatch(r"\d+\.\d+\.\d+", result.get("version", ""))
            or result.get("tag") != "v" + result["version"]
            or type(result.get("publish")) is not bool):
        raise ValueError("Invalid stable plan")
    if "targets" in result:
        plan_build_targets(result)
    return result


# The first Monday of the fortnightly stable cadence. A scheduled run publishes only every
# second Monday from here; a manual dispatch publishes on any day.
CADENCE_START = date(2026, 12, 14)


# While this file exists, no stable release publishes (the unified protocol waits for move day).
# It is the one hold for every stable path: the tap receiver only accepts candidates this plan made.
STABLE_HOLD = Path(__file__).resolve().parent / "stable-hold.txt"


def cadence_due(today):
    days = (today - CADENCE_START).days
    return days >= 0 and days % 14 == 0


def make(output):
    source = _capture(["git", "rev-parse", "HEAD"]).strip()
    event = os.environ["GITHUB_EVENT_NAME"]
    publish = event != "pull_request"
    if publish and os.environ.get("GITHUB_REF") != "refs/heads/main":
        raise ValueError("Stable publication only runs from main")
    if _capture(["git", "status", "--porcelain"]).strip():
        raise ValueError("Release source must be clean")
    off_week = event == "schedule" and not cadence_due(datetime.now(timezone.utc).date())
    if publish and not off_week and STABLE_HOLD.exists():
        raise SystemExit("Stable release held: scripts/release/stable-hold.txt exists. "
                         "Stable releases are held until move day for the unified protocol. "
                         "Nightly and next are not affected. Lift it by deleting that file in a PR to main.\n\n"
                         + STABLE_HOLD.read_text())
    if publish and not off_week:
        # Stop at once when a gate of this source was cancelled or failed; wait only for running gates.
        choose_source(source)
    formula = api(f"repos/{TAP}/contents/Formula/lastdb.rb?ref=main")
    match = re.search(r'^\s*version "(\d+)\.(\d+)\.(\d+)"', base64.b64decode(formula["content"]).decode(), re.M)
    if match is None:
        raise ValueError("The stable formula has no explicit numeric version")
    from stable_versions import choose, source_floor
    floor = source_floor(_capture(["git", "rev-parse", "--show-toplevel"]).strip())
    version = choose(".".join(match.groups()), source, os.environ["GITHUB_RUN_ID"], floor)
    plan = {"repository": "EdgeVector/lastdb", "source": source, "version": version,
            "base": os.environ.get("BASE_SHA") or _capture(["git", "rev-parse", "HEAD^"]).strip(),
            "tag": "v" + version, "publish": publish, "event_name": event,
            "epoch": int(_capture(["git", "show", "-s", "--format=%ct", source])),
            "targets": sorted(TARGETS),
            "run_url": f"https://github.com/EdgeVector/lastdb/actions/runs/{os.environ['GITHUB_RUN_ID']}"}
    marker = f"<!-- lastdb-stable:v1 source={source} "
    rows = api(f"repos/{TAP}/releases?per_page=100")
    skip = publish and (off_week or any(not row["draft"] and not row["prerelease"] and marker in row.get("body", "") for row in rows))
    Path(output).write_text(json.dumps(plan, indent=2) + "\n")
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        for key in ("source", "version", "tag", "base"):
            stream.write(f"{key}={plan[key]}\n")
        stream.write(f"skip={str(skip).lower()}\n")
    return plan


def verify_signature(directory, signing):
    """The pair carries its manifest's signature; developer-id must also pass Gatekeeper as notarized."""
    notarized = False
    for name in ("lastdb", "lastdbd"):
        path = str(directory / name)
        subprocess.run(["codesign", "--verify", "--strict", "--verbose=2", path],
                       check=True, capture_output=True, text=True, timeout=60)
        if signing != "developer-id":
            continue
        details = subprocess.run(["codesign", "--display", "--verbose=4", path],
                                 capture_output=True, text=True, timeout=60).stderr
        if "Authority=Developer ID Application" not in details or "runtime" not in details:
            raise RuntimeError(f"{name} lacks the Developer ID signature or the hardened runtime")
        # Gatekeeper reads the ticket of a bare executable online; retry a transient lookup briefly.
        for attempt in range(3):
            check = subprocess.run(["spctl", "--assess", "--type", "open", "--context",
                                    "context:primary-signature", "-vv", path],
                                   capture_output=True, text=True, timeout=120)
            if check.returncode == 0 and "Notarized Developer ID" in check.stdout + check.stderr:
                break
            time.sleep(5)
        else:
            raise RuntimeError(f"Gatekeeper does not accept {name} as a notarized Developer ID program")
        notarized = True
    return {"signing": signing, "codesign_verified": True, "notarized": notarized}


def smoke_release(plan_path, bundles, output):
    """Run the shipped Mac bundle once and fail fast. It replaces the one-hour window."""
    from harness import HOME_FORMAT
    from nightly_package import digest, document, validate_bundle
    from nightly_probe import OwnedNode, operations, unpack
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "operations"))
    import app_contract_conformance
    plan = load(plan_path)
    output.mkdir(parents=True)
    started, beginning = datetime.now(timezone.utc), time.monotonic()
    validate_bundle(bundles, TARGET, plan)
    bundle = bundles / f"lastdb-{TARGET}.tar.gz"
    manifest = document(bundles / f"lastdb-{TARGET}.manifest.json")
    if plan["publish"] and manifest.get("signing") != "developer-id":
        raise ValueError("A published release requires the Developer ID signed and notarized bundle")
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), output, plan["version"])
    try:
        unpack(bundle, manifest, node.binaries, plan["version"], plan["source"])
        signature = verify_signature(node.binaries, manifest["signing"])
        # Start to one ok health check, 8 records written and read by key and by range, an
        # update, a clean stop and start, a crash stop and start, and reads after each.
        version = operations(node)
        # Every one-node behavior the app contract promises to an installed app, on the same shipped
        # bytes: each case after a start, a clean restart and a crash.
        contract = app_contract_conformance.run(node)
        node.stop()
    finally:
        node.close()
    duration = time.monotonic() - beginning
    checks = ("bundle", "signature", "health", "keyed_read", "range_read", "update",
              "clean_restart", "crash_recovery", "app_contract", "clean_stop")
    write_json(output / "smoke.json", {
        "schema": "lastdb.stable.smoke.v1", "source": plan["source"], "version": plan["version"],
        "target": TARGET, "bundle_sha256": digest(bundle), **signature,
        "api_version": version["api_version"], "app_api_version": version["app_api_version"],
        "home_format": HOME_FORMAT,
        "started_at": started.isoformat(), "ended_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(duration, 1),
        "checks": {name: True for name in checks}, "passed": True,
        "app_contract_behaviors": contract["behaviors"],
        "daemon_stopped": True, "home_removed": True, "run_url": plan["run_url"]})
    line = (f"Stable smoke test passed in {duration:.1f} seconds on {TARGET} "
            f"({signature['signing']}, notarized: {signature['notarized']}).")
    print(line, flush=True)
    with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a") as stream:
        stream.write(line + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("plan").add_argument("--plan", type=Path, required=True)
    gates_cmd = sub.add_parser("gates")
    gates_cmd.add_argument("--plan", type=Path, required=True)
    gates_cmd.add_argument("--wait-seconds", type=int, default=RELEASE_GATE_WAIT_SECONDS)
    bundle_cmd = sub.add_parser("smoke")
    bundle_cmd.add_argument("--plan", type=Path, required=True)
    bundle_cmd.add_argument("--bundles", type=Path, required=True)
    bundle_cmd.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "plan":
        print(json.dumps(make(args.plan), sort_keys=True))
    elif args.command == "gates":
        print(json.dumps(wait_gates(load(args.plan), args.wait_seconds), sort_keys=True))
    else:
        smoke_release(args.plan, args.bundles, args.output)


if __name__ == "__main__":
    main()
