"""Bind a stable delivery outcome to the real DEV updater and PROD publication."""

import json
import os
import re
import subprocess

from nightly_plan import REPOSITORY
from stable_plan import TARGET
from stable_tap import api


def jobs(run):
    result = api(f'repos/{REPOSITORY}/actions/runs/{run["id"]}/attempts/{run["run_attempt"]}/jobs?per_page=100')
    if result["total_count"] != len(result["jobs"]):
        raise RuntimeError("Publication job evidence is incomplete")
    return result["jobs"]


def trusted(run):
    return (run.get("head_branch") == "main" and run.get("path") == ".github/workflows/node-list-publish.yml"
            and run.get("head_repository", {}).get("full_name") == REPOSITORY
            and run.get("event") in ("workflow_run", "workflow_dispatch"))


def current_publication(plan, tag):
    if tag != plan["tag"]:
        raise RuntimeError("The actual publication selected a different stable release")
    run = api(f'repos/{REPOSITORY}/actions/runs/{os.environ["GITHUB_RUN_ID"]}')
    if not trusted(run) or str(run["run_attempt"]) != os.environ["GITHUB_RUN_ATTEMPT"]:
        raise RuntimeError("The delivery outcome is outside its actual publication attempt")
    rows = jobs(run)
    required = {"List the release in DEV", "Targets the DEV list holds",
                f"Updater proof ({TARGET})", "List the release in PROD"}
    for name in required:
        selected = [row for row in rows if row["name"] == name]
        if len(selected) != 1 or selected[0].get("conclusion") != "success":
            raise RuntimeError("DEV listing, real updater proof and PROD publication did not all pass")
        if name.startswith("Updater proof") and not any(
                step["name"] == "Prove the updater" and step.get("conclusion") == "success"
                for step in selected[0].get("steps", [])):
            raise RuntimeError("The real updater command did not complete")
    return run["html_url"]


def verified_publication(plan, archive, since):
    for page in range(1, 11):
        result = api(f'repos/{REPOSITORY}/actions/workflows/node-list-publish.yml/runs?branch=main&per_page=100&page={page}')
        rows = result["workflow_runs"]
        for run in rows:
            if run["created_at"] < since:
                continue
            if not trusted(run) or run.get("status") != "completed" or run.get("conclusion") != "success":
                continue
            selected = [row for row in jobs(run) if row["name"] == "Verify complete stable delivery"
                        and row.get("conclusion") == "success"]
            if len(selected) != 1:
                continue
            output = subprocess.run(["gh", "api", f'repos/{REPOSITORY}/actions/jobs/{selected[0]["id"]}/logs'],
                                    check=True, capture_output=True, text=True, timeout=90).stdout
            if len(output) > 10 * 1024 * 1024:
                raise RuntimeError("Publication outcome exceeds its bounded log size")
            for match in re.finditer(r"(?m)^\d{4}-\d{2}-\d{2}T\S+Z stable_delivery_verified (\{[^\n]+\})$", output):
                proof = json.loads(match[1])
                if (proof.get("schema") == "lastdb.stable.delivery.outcome/v1"
                        and proof.get("version") == plan["version"] and proof.get("source") == plan["source"]
                        and proof.get("archive_sha256") == archive and proof.get("native_run") == plan["run_url"]
                        and proof.get("updater_proof_run") == run["html_url"]):
                    return run["html_url"]
        if len(rows) < 100 or (rows and min(run["created_at"] for run in rows) < since):
            break
    raise RuntimeError("No completed exact-release DEV updater and PROD publication outcome was found")
