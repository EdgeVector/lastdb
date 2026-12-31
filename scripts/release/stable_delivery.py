#!/usr/bin/env python3
"""Verify one complete stable delivery, independently of green preview jobs."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from nightly_package import digest
from nightly_plan import MetadataError, REPOSITORY
from node_list_read import node_index, pinned_keys, read_verified
from stable_plan import TAP, TARGET, load
from stable_qualification import completed_qualification
from stable_tap import api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-tag")
    parser.add_argument("--proof-only", action="store_true")
    args = parser.parse_args()
    if args.proof_only and not args.publication_tag:
        raise RuntimeError("Proof-only qualification requires its actual publication tag")
    if os.environ.get("GITHUB_REPOSITORY") != REPOSITORY or os.environ.get("GITHUB_REF") != "refs/heads/main":
        raise RuntimeError("Stable delivery observation requires its accepted main")
    release = api(f"repos/{TAP}/releases/latest")
    if (release.get("draft") or release.get("prerelease")
            or release.get("author", {}).get("login") != "github-actions[bot]"):
        raise RuntimeError("The latest stable release is not finalized")
    with tempfile.TemporaryDirectory(prefix="stable-delivery-") as temporary:
        folder = Path(temporary)
        download = subprocess.run(["gh", "release", "download", release["tag_name"], "--repo", TAP,
                        "--pattern", "stable.json", "--dir", str(folder)],
                       check=False, capture_output=True, timeout=90)
        if download.returncode:
            status = re.search(rb"HTTP[ /](\d{3})", download.stderr)
            raise RuntimeError("Stable metadata download failed" + (" (HTTP " + status[1].decode() + ")" if status else ""))
        path = folder / "stable.json"
        assets = [row for row in release["assets"] if row["name"] == "stable.json"]
        if len(assets) != 1 or assets[0].get("digest") != "sha256:" + digest(path):
            raise RuntimeError("Stable metadata differs from its release digest")
        document = json.loads(path.read_text())
        if document.get("schema") != "lastdb.stable.release.v1":
            raise RuntimeError("Stable metadata has an unsupported schema")
        plan_path = folder / "plan.json"
        plan_path.write_text(json.dumps(document["plan"]))
        plan = load(plan_path)
        proof = document["smoke"]
    archive = proof["bundle_sha256"]
    if (not plan["publish"] or release["tag_name"] != plan["tag"]
            or proof.get("passed") is not True or proof.get("source") != plan["source"]
            or proof.get("version") != plan["version"] or proof.get("target") != TARGET
            or not completed_qualification(plan, archive, release)):
        raise RuntimeError("Stable delivery lacks exact-source operational qualification")
    # Compare current accepted formula bytes as well as the recorded qualification.
    from stable_qualification import exact_formula
    exact_formula(plan, archive, "main")
    run_id = plan["run_url"].rsplit("/", 1)[1]
    if re.fullmatch(r"[1-9][0-9]*", run_id) is None:
        raise RuntimeError("Native publication identity is invalid")
    run = api(f"repos/{REPOSITORY}/actions/runs/{run_id}")
    if (run.get("head_sha") != plan["source"] or run.get("head_branch") != "main"
            or run.get("head_repository", {}).get("full_name") != REPOSITORY
            or run.get("path") != ".github/workflows/stable-release.yml"):
        raise RuntimeError("The original native publication is incomplete")
    # A recovery rerun leaves the run queued or in progress. Report pending so
    # the hourly rollout retries later instead of failing as incomplete.
    if run.get("status") != "completed":
        print("stable_delivery_pending " + json.dumps(
            {"native_run": plan["run_url"], "status": run.get("status")}, sort_keys=True))
        return
    if run.get("conclusion") != "success":
        raise RuntimeError("The original native publication is incomplete")
    rollout = {}
    for environment in ("dev", "prod"):
        found = read_verified(node_index(environment), "stable", TARGET, pinned_keys(environment))
        if found is None:
            raise RuntimeError("A stable signed node list is absent")
        entries = [row for row in found[0]["releases"] if row["status"] == "active"]
        if (not entries or entries[0]["version"] != plan["version"]
                or entries[0]["source_git_oid"] != plan["source"]
                or entries[0]["archive_sha256"] != archive):
            raise RuntimeError("A stable signed node list does not match the qualified formula")
        rollout[environment] = entries[0]["rollout"]["percent"]
    from stable_delivery_proof import SCHEMA, current_publication, record_publication, verified_publication
    publication = (current_publication(plan, args.publication_tag, args.proof_only) if args.publication_tag
                   else verified_publication(plan, archive))
    outcome = {"schema": SCHEMA, "version": plan["version"], "source": plan["source"],
               "archive_sha256": archive, "native_run": plan["run_url"],
               "rollout_percent": rollout, **publication}
    if args.publication_tag:
        record_publication(plan, outcome)
    print("stable_delivery_verified " + json.dumps(outcome, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        if isinstance(error, MetadataError):
            message = f"GitHub request failed (HTTP {error.http_status}, remaining core budget {error.ratelimit_remaining})"
        else:
            message = str(error) if type(error) is RuntimeError else type(error).__name__
        print("::error::Stable delivery verification failed: " + message)
        raise SystemExit(1) from None
