#!/usr/bin/env python3
"""Verify a qualified native candidate and publish it under the tap's own workflow token."""

import argparse
import os
from pathlib import Path
import re
import shutil
import tempfile

from git_refs import SHA, checked, read_ref
from nightly_package import MAX_FILE, TARGETS, digest, document, validate_bundle
from nightly_plan import REPOSITORY, _capture
from stable_candidate import EXTRA_FILES, WAIT_SECONDS, asset_names, candidate_tag
from stable_plan import TAP, TARGET, load, plan_build_targets
from stable_publish import formula_text, merged_promotion, release, smoke, tap_pr
from stable_notes import notes_for, put_in_body
from stable_qualification import qualify
from stable_tap import api, retry_rate_limits_for


def context(args):
    if os.environ.get("GITHUB_REPOSITORY") != TAP or os.environ.get("GITHUB_EVENT_NAME") not in ("push", "workflow_dispatch"):
        raise ValueError("Stable receiver must run in the tap-owned publication workflow")
    if not SHA.fullmatch(args.source) or not re.fullmatch(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)", args.version):
        raise ValueError("The receiver source or version is invalid")
    native = Path(__file__).resolve().parents[2]
    if checked(["rev-parse", "HEAD"], cwd=native).strip() != args.source:
        raise ValueError("The receiver code differs from the selected accepted native source")
    checked(["merge-base", "--is-ancestor", args.source, "origin/main"], cwd=native)
    plan = {"source": args.source, "version": args.version, "run_url": args.validation_url}
    if candidate_tag(plan) != args.candidate:
        raise ValueError("The candidate does not bind this version, source and native run")
    expected = (f'Promote smoke-tested LastDB {args.version}\n\nLastDB-Publisher: v1\n'
                f'Source: {args.source}\nValidation: {args.validation_url}\nCandidate: {args.candidate}')
    if checked(["show", "-s", "--format=%B", "HEAD"], cwd=args.tap_root).strip() != expected:
        raise ValueError("The formula commit differs from its selected publication context")
    commit = checked(["rev-parse", "HEAD"], cwd=args.tap_root).strip()
    parents = checked(["rev-list", "--parents", "-n", "1", "HEAD"], cwd=args.tap_root).split()
    if len(parents) != 2:
        raise ValueError("The formula publication must have exactly one parent")
    checked(["merge-base", "--is-ancestor", parents[1], "origin/main"], cwd=args.tap_root)
    if read_ref(TAP, "refs/tags/v" + args.version) != parents[1]:
        raise ValueError("The formula publication differs from its immutable tagged parent")
    changed = set(checked(["diff", "--name-only", parents[1], commit], cwd=args.tap_root).splitlines())
    if changed != {"Formula/lastdb.rb", "Formula/folddb.rb"}:
        raise ValueError("The publication changes files outside its two formulas")
    return plan, commit


def required_native_jobs(plan):
    """Prerequisite jobs for the plan's frozen targets; Linux only when the plan built it."""
    required = {"plan", "source-gates", "Packaged SDKs on the candidate node", "smoke", "attest"}
    required.update(f"build ({target})" for target in plan_build_targets(plan))
    return required


def native_run(plan):
    run_id = plan["run_url"].rsplit("/", 1)[1]
    run = api(f"repos/{REPOSITORY}/actions/runs/{run_id}")
    if (run.get("head_sha") != plan["source"] or run.get("head_branch") != "main"
            or run.get("path") != ".github/workflows/stable-release.yml"
            or run.get("head_repository", {}).get("full_name") != REPOSITORY
            or run.get("event") not in ("push", "workflow_dispatch", "schedule")):
        raise ValueError("The native run is not the accepted stable publication context")
    required = required_native_jobs(plan)
    final_jobs = {"publish", "Notify on failure",
                  "Notify on failure / Open, update, or close the workflow issue"}
    jobs = api(f"repos/{REPOSITORY}/actions/runs/{run_id}/jobs?filter=latest&per_page=100")
    rows = jobs.get("jobs", [])
    if (jobs.get("total_count") != len(rows) or len({row.get("name") for row in rows}) != len(rows)
            or {row.get("name") for row in rows} - required - final_jobs
            or any(not any(row.get("name") == name and row.get("status") == "completed"
                           and row.get("conclusion") == "success" for row in rows) for name in required)):
        raise ValueError("The exact native build, signing, gates, compatibility, smoke and attestation jobs did not all pass")
    # The publication wait may time out after producing these qualified bytes.
    # Recovery still requires every prerequisite; failure of a prerequisite is fatal.


def download(args, folder):
    row = api(f"repos/{REPOSITORY}/releases/tags/{args.candidate}")
    marker = f'<!-- lastdb-stable-candidate:v1 source={args.source} version={args.version} -->'
    if (row.get("author", {}).get("login") != "github-actions[bot]" or row.get("draft") is not False
            or row.get("prerelease") is not True or marker not in row.get("body", "")
            or args.validation_url not in row.get("body", "")):
        raise ValueError("The native candidate is not the immutable qualified workflow release")
    expected = asset_names() | EXTRA_FILES
    assets = row.get("assets", [])
    if len(assets) != len(expected) or {asset.get("name") for asset in assets} != expected:
        raise ValueError("The candidate asset set differs from the closed transfer contract")
    for asset in assets:
        if (asset.get("state") != "uploaded" or type(asset.get("size")) is not int
                or not 0 < asset["size"] <= 2 * MAX_FILE
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", asset.get("digest", ""))):
            raise ValueError("The candidate has invalid asset metadata")
        _capture(["gh", "release", "download", args.candidate, "--repo", REPOSITORY,
                  "--dir", str(folder), "--pattern", asset["name"]], timeout=300)
        path = folder / asset["name"]
        if path.is_symlink() or not path.is_file() or path.stat().st_size != asset["size"] or "sha256:" + digest(path) != asset["digest"]:
            raise ValueError("The downloaded candidate differs from immutable asset metadata")


def verify(args, selected, folder):
    plan = load(folder / "stable-plan.json")
    if (any(plan.get(key) != value for key, value in selected.items()) or not plan["publish"]
            or plan["tag"] != "v" + args.version):
        raise ValueError("The attested plan differs from the formula's selected context")
    workflow = f"{REPOSITORY}/.github/workflows/stable-release.yml"
    attested = EXTRA_FILES | {name for name in asset_names() if name not in {"stable.json", "SHA256SUMS.txt"}}
    for name in sorted(attested):
        _capture(["gh", "attestation", "verify", str(folder / name), "--repo", REPOSITORY,
                  "--signer-workflow", workflow, "--signer-digest", args.source,
                  "--source-digest", args.source, "--source-ref", "refs/heads/main",
                  "--deny-self-hosted-runners"], timeout=180)
    proof = smoke(folder, plan)
    if document(folder / "stable.json") != {"schema": "lastdb.stable.release.v1", "plan": plan, "smoke": proof}:
        raise ValueError("Stable metadata differs from its attested plan and smoke proof")
    hashes = {name: digest(folder / name) for name in asset_names() - {"SHA256SUMS.txt"}}
    expected_sums = "".join(f"{value}  {name}\n" for name, value in sorted(hashes.items()))
    if (folder / "SHA256SUMS.txt").read_text() != expected_sums:
        raise ValueError("Stable checksums differ from the qualified files")
    hashes["SHA256SUMS.txt"] = digest(folder / "SHA256SUMS.txt")
    for target in TARGETS:
        native = validate_bundle(folder, target, plan)
        if native["proof"]["api_version"] != proof["api_version"]:
            raise ValueError("The package and attested smoke proof report different interfaces")
    mac_hash = hashes[f"lastdb-{TARGET}.tar.gz"]
    for name in ("lastdb", "folddb"):
        url = f'https://github.com/{TAP}/releases/download/{plan["tag"]}/lastdb-{TARGET}.tar.gz'
        expected = formula_text(name, plan["version"], url, mac_hash)
        path = args.tap_root / "Formula" / (name + ".rb")
        if path.is_symlink() or path.read_text() != expected:
            raise ValueError("The proposed formula does not name the exact qualified bytes")
    native_run(plan)
    from nightly_gates import wait_gates
    wait_gates(plan, wait_seconds=0)
    return plan, proof, hashes, mac_hash


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tap-root", type=Path, required=True)
    for name in ("source", "validation-url", "candidate", "version"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    selected, commit = context(args)
    deadline = retry_rate_limits_for(WAIT_SECONDS)
    with tempfile.TemporaryDirectory(prefix="lastdb-stable-receive-") as temporary:
        folder = Path(temporary)
        download(args, folder)
        plan, proof, hashes, mac_hash = verify(args, selected, folder)
        # Only the original public release files reach the tap; source receipts stay
        # in the immutable native candidate and normal CI artifacts, never Git.
        publish = folder / "publish"
        publish.mkdir()
        for name in asset_names():
            shutil.copy2(folder / name, publish / name)
        result = release(plan, publish, hashes, proof)
        pr = tap_pr(plan, commit, deadline=deadline)
        if merged_promotion(plan, mac_hash) is None:
            raise ValueError("The merged formula differs from this qualified publication")
        qualification = qualify(plan, mac_hash, deadline)
        native_run(plan)
        body = re.sub(r"\n*Tap qualification: https://github\.com/EdgeVector/homebrew-lastdb/actions/runs/[1-9][0-9]*\n*", "", result["body"])
        body += "\n\nTap qualification: " + qualification
        try:
            # Release notes from the merged PRs since the previous stable. A GitHub read
            # failure must not block a qualified release: the notes are then a compare link.
            notes, _ = notes_for(plan["version"], plan["source"])
        except Exception as error:
            print(f"Release notes unavailable: {error}", flush=True)
            notes = ("## What changed in " + plan["version"] + "\n\nThe list of changes could not be built. "
                     f"See https://github.com/{REPOSITORY}/commits/{plan['source']}.\n")
        body = put_in_body(body, notes)
        api(f'repos/{TAP}/releases/{result["id"]}', "PATCH",
            {"prerelease": False, "make_latest": "true", "body": body})
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            summary.write(f'Published {plan["tag"]} after the exact formula PR and qualification.\n\n{pr["html_url"]}\n\n{qualification}\n')


if __name__ == "__main__":
    main()
