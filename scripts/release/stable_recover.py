#!/usr/bin/env python3
"""Complete the original native run after its signed tap publication finalizes."""

import json
import os
from pathlib import Path
import subprocess
import tempfile

from nightly_plan import REPOSITORY
from stable_plan import TAP, TARGET, load
from stable_qualification import completed_qualification
from stable_receive import native_run
from stable_tap import api


def main():
    if (os.environ.get("GITHUB_REPOSITORY") != REPOSITORY
            or os.environ.get("GITHUB_REF") != "refs/heads/main"):
        raise RuntimeError("Native recovery requires its own accepted main")
    release = api(f"repos/{TAP}/releases/latest")
    if release.get("draft") or release.get("prerelease"):
        raise ValueError("The latest tap release is not finalized")
    with tempfile.TemporaryDirectory(prefix="stable-recovery-") as temporary:
        folder = Path(temporary)
        subprocess.run(["gh", "release", "download", release["tag_name"], "--repo", TAP,
                        "--pattern", "stable.json", "--dir", str(folder)],
                       capture_output=True, check=True, timeout=90)
        path = folder / "stable.json"
        from nightly_package import digest
        assets = [row for row in release["assets"] if row["name"] == "stable.json"]
        if len(assets) != 1 or assets[0].get("digest") != "sha256:" + digest(path):
            raise ValueError("Published stable metadata differs from its release asset")
        document = json.loads(path.read_text())
        plan_path = folder / "plan.json"
        plan_path.write_text(json.dumps(document["plan"]))
        plan = load(plan_path)
        proof = document["smoke"]
        if (release["tag_name"] != plan["tag"] or not plan["publish"]
                or proof.get("passed") is not True or proof.get("source") != plan["source"]
                or proof.get("version") != plan["version"] or proof.get("target") != TARGET
                or not completed_qualification(plan, proof["bundle_sha256"], release)):
            raise ValueError("The finalized release lacks exact-source operational qualification")
    native_run(plan)
    run_id = plan["run_url"].rsplit("/", 1)[1]
    run = api(f"repos/{REPOSITORY}/actions/runs/{run_id}")
    if run["status"] != "completed":
        print("The original native publication is active; recovery leaves it in control.")
        return
    if run["conclusion"] == "success":
        print(f'Stable {plan["version"]} native completion is already verified.')
        return
    if run.get("run_attempt", 1) >= 3:
        raise RuntimeError("Native publication exhausted its recovery attempts; operator diagnosis is required")
    if run["conclusion"] not in ("failure", "timed_out", "cancelled"):
        raise ValueError("Native publication has an unsupported recovery state")
    # Only failed jobs rerun. The original source, plan, signed bytes and passed
    # prerequisites remain fixed; normal workflow completion publishes node lists.
    api(f"repos/{REPOSITORY}/actions/runs/{run_id}/rerun-failed-jobs", "POST")
    print(f'Resumed the original qualified native publication: {plan["run_url"]}; completion is pending.')


if __name__ == "__main__":
    main()
