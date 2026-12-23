"""Bind stable completion to the tap's real accepted-main qualification run."""

import base64
import os
import re
import time

from git_refs import read_ref
from stable_formula import qualified_formula_text
from stable_plan import TAP, TARGET
from stable_tap import api

WORKFLOW = "post-promotion-qualification.yml"


def exact_formula(plan, mac_hash, ref):
    formula_text = qualified_formula_text(plan.get("source"))
    url = f'https://github.com/{TAP}/releases/download/{plan["tag"]}/lastdb-{TARGET}.tar.gz'
    for name in ("lastdb", "folddb"):
        row = api(f"repos/{TAP}/contents/Formula/{name}.rb?ref={ref}")
        if (row.get("type") != "file" or row.get("encoding") != "base64"
                or base64.b64decode(row["content"], validate=False).decode() != formula_text(name, plan["version"], url, mac_hash)):
            raise ValueError("The qualification formula differs from the exact qualified publication")


def successful_run(plan, mac_hash, run):
    if (run.get("head_branch") != "main" or run.get("head_repository", {}).get("full_name") != TAP
            or run.get("path") != ".github/workflows/" + WORKFLOW
            or run.get("event") not in ("push", "workflow_dispatch")
            or run.get("status") != "completed" or run.get("conclusion") != "success"
            or re.fullmatch(r"[0-9a-f]{40}", run.get("head_sha", "")) is None):
        raise ValueError("The tap qualification is not a successful accepted-main product operation")
    exact_formula(plan, mac_hash, run["head_sha"])


def completed_qualification(plan, mac_hash, release):
    matches = re.findall(r"^Tap qualification: (https://github\.com/EdgeVector/homebrew-lastdb/actions/runs/([1-9][0-9]*))$",
                         release.get("body", ""), re.M)
    if not matches:
        return False
    if len(matches) != 1:
        raise ValueError("The stable release has ambiguous qualification receipts")
    run = api(f"repos/{TAP}/actions/runs/{matches[0][1]}")
    successful_run(plan, mac_hash, run)
    return True


def qualify(plan, mac_hash, deadline):
    from stable_publish import merged_promotion
    # The tap receiver executes this part of the signed publisher.
    if os.environ.get("GITHUB_REPOSITORY") != TAP:
        raise RuntimeError("Qualification may only be started by the tap receiver")
    dispatched = {}
    while time.monotonic() < deadline:
        if merged_promotion(plan, mac_hash) is None:
            raise ValueError("Accepted tap main no longer names this qualified version")
        main = read_ref(TAP, "refs/heads/main")
        runs = api(f"repos/{TAP}/actions/workflows/{WORKFLOW}/runs?head_sha={main}&per_page=100").get("workflow_runs", [])
        candidates = [run for run in runs if run.get("head_sha") == main
                      and run.get("head_branch") == "main" and run.get("event") in ("push", "workflow_dispatch")]
        run = max(candidates, key=lambda item: item["id"]) if candidates else None
        if run and run.get("status") == "completed" and run.get("conclusion") == "success":
            successful_run(plan, mac_hash, run)
            return run["html_url"]
        active = any(run.get("status") != "completed" for run in candidates)
        if not active and main not in dispatched:
            # repo-layer-check-ok: The tap receiver can retry only its own qualification.
            api(f"repos/{TAP}/actions/workflows/{WORKFLOW}/dispatches", "POST", {"ref": "main"})
            dispatched[main] = max((item["id"] for item in candidates), default=0)
        elif not active and candidates and main in dispatched:
            latest = max(candidates, key=lambda item: item["id"])
            # Give a dispatch time to appear; the old failure is not a new result.
            if latest["id"] > dispatched[main]:
                raise RuntimeError("Post-promotion qualification did not pass: " + latest["html_url"])
        print("Waiting for accepted-main Homebrew post-promotion qualification", flush=True)
        time.sleep(min(30, max(0, deadline - time.monotonic())))
    raise RuntimeError("Homebrew post-promotion qualification remains incomplete")
