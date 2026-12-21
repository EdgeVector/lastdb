"""Store and read typed stable completion in GitHub Checks, without scraping logs."""

import json
import os
import re

from nightly_plan import ACTIONS_APP_ID, REPOSITORY
from stable_plan import TARGET
from stable_tap import api

NAME = "stable-delivery-v1"
SCHEMA = "lastdb.stable.delivery.outcome/v1"


def trusted(run):
    return (run.get("head_branch") == "main" and run.get("path") == ".github/workflows/node-list-publish.yml"
            and run.get("head_repository", {}).get("full_name") == REPOSITORY
            and run.get("event") in ("workflow_run", "workflow_dispatch"))


def current_publication(plan, tag, proof_only):
    if tag != plan["tag"]:
        raise RuntimeError("The actual publication selected a different stable release")
    run = api(f'repos/{REPOSITORY}/actions/runs/{os.environ["GITHUB_RUN_ID"]}')
    if not trusted(run) or str(run["run_attempt"]) != os.environ["GITHUB_RUN_ATTEMPT"]:
        raise RuntimeError("The delivery outcome is outside its actual publication attempt")
    result = api(f'repos/{REPOSITORY}/actions/runs/{run["id"]}/attempts/{run["run_attempt"]}/jobs?per_page=100')
    if result["total_count"] != len(result["jobs"]):
        raise RuntimeError("Publication job evidence is incomplete")
    required = {"List the release in DEV": "skipped" if proof_only else "success",
                "Targets the DEV list holds": "success", f"Updater proof ({TARGET})": "success",
                "List the release in PROD": "skipped" if proof_only else "success"}
    for name, conclusion in required.items():
        selected = [row for row in result["jobs"] if row["name"] == name]
        if len(selected) != 1 or selected[0].get("conclusion") != conclusion:
            raise RuntimeError("The actual listing, updater and publication stages differ from their required mode")
        if name.startswith("Updater proof") and not any(
                step["name"] == "Prove the updater" and step.get("conclusion") == "success"
                for step in selected[0].get("steps", [])):
            raise RuntimeError("The real updater command did not complete")
    return {"updater_proof_run": run["html_url"], "updater_proof_attempt": run["run_attempt"],
            "proof_mode": "existing-publication-verified" if proof_only else "new-publication"}


def checks(plan):
    rows = []
    for page in range(1, 11):
        result = api(f'repos/{REPOSITORY}/commits/{plan["source"]}/check-runs?check_name={NAME}&filter=all&per_page=100&page={page}')
        rows.extend(result["check_runs"])
        if len(result["check_runs"]) < 100:
            if len(rows) != result["total_count"]:
                raise RuntimeError("Stable completion record discovery is incomplete")
            return rows
    raise RuntimeError("Stable completion record discovery exceeds its bounded scope")


def record_publication(plan, outcome):
    identity = f'{NAME}:{os.environ["GITHUB_RUN_ID"]}:{os.environ["GITHUB_RUN_ATTEMPT"]}'
    existing = [row for row in checks(plan) if row.get("external_id") == identity]
    if existing:
        if len(existing) != 1 or json.loads(existing[0]["output"]["summary"]) != outcome:
            raise RuntimeError("An existing completion record differs from this exact operation")
        return
    api(f"repos/{REPOSITORY}/check-runs", "POST", {
        "name": NAME, "head_sha": plan["source"], "status": "completed", "conclusion": "success",
        "external_id": identity, "details_url": outcome["updater_proof_run"],
        "output": {"title": "Stable " + plan["version"] + " delivery verified",
                   "summary": json.dumps(outcome, sort_keys=True)}})


def verified_publication(plan, archive):
    for row in sorted(checks(plan), key=lambda item: item["id"], reverse=True):
        if (row.get("name") != NAME or row.get("head_sha") != plan["source"]
                or row.get("app", {}).get("id") != ACTIONS_APP_ID
                or row.get("status") != "completed" or row.get("conclusion") != "success"):
            continue
        proof = json.loads(row["output"]["summary"])
        match = re.fullmatch(r"https://github\.com/" + re.escape(REPOSITORY) + r"/actions/runs/([1-9][0-9]*)",
                             proof.get("updater_proof_run", ""))
        attempt = proof.get("updater_proof_attempt")
        if (not match or type(attempt) is not int or attempt < 1 or proof.get("schema") != SCHEMA
                or proof.get("version") != plan["version"] or proof.get("source") != plan["source"]
                or proof.get("archive_sha256") != archive or proof.get("native_run") != plan["run_url"]
                or proof.get("proof_mode") not in ("new-publication", "existing-publication-verified")
                or row.get("external_id") != f"{NAME}:{match[1]}:{attempt}"):
            continue
        # Actions rewrites details_url to its check page. Identity is the typed
        # run/attempt plus external_id, issuer, source, digest and actual run.
        run = api(f"repos/{REPOSITORY}/actions/runs/{match[1]}/attempts/{attempt}")
        if trusted(run) and run.get("status") == "completed" and run.get("conclusion") == "success":
            return {key: proof[key] for key in ("updater_proof_run", "updater_proof_attempt", "proof_mode")}
    raise RuntimeError("No completed exact-release updater and publication record was found")
