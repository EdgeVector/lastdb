"""Native-owned signed candidate and Git-only handoff to the tap's own publisher."""

import json
import os
from pathlib import Path
import re
import tempfile
import time

from git_refs import checked, clone, create_ref, read_ref
from nightly_package import TARGETS, digest
from nightly_plan import MetadataError, REPOSITORY, _capture
from stable_tap import api, run_with_rate_limit_retries

WAIT_SECONDS = 140 * 60
EXTRA_FILES = {"stable-plan.json", "smoke.json"}


def candidate_tag(plan):
    match = re.fullmatch(r"https://github\.com/EdgeVector/lastdb/actions/runs/([1-9][0-9]*)", plan["run_url"])
    if match is None:
        raise ValueError("The stable plan has no exact native run URL")
    return f'stable-candidate-{plan["version"]}-{plan["source"][:9]}-{match[1]}'


def asset_names():
    return {f"lastdb-{target}{suffix}" for target in TARGETS
            for suffix in (".tar.gz", ".manifest.json", ".proof.json")} | {"stable.json", "SHA256SUMS.txt"}


def prepare(plan, plan_path, bundles, proof, smoke):
    (bundles / "stable.json").write_text(json.dumps(
        {"schema": "lastdb.stable.release.v1", "plan": plan, "smoke": smoke}, indent=2, sort_keys=True) + "\n")
    hashes = {path.name: digest(path) for path in bundles.iterdir()}
    (bundles / "SHA256SUMS.txt").write_text(
        "".join(f"{value}  {name}\n" for name, value in sorted(hashes.items())))
    hashes["SHA256SUMS.txt"] = digest(bundles / "SHA256SUMS.txt")
    if set(hashes) != asset_names():
        raise ValueError("Stable candidate contains unexpected assets")
    return hashes


def publish_candidate(plan, plan_path, bundles, proof):
    tag = candidate_tag(plan)
    create_ref(REPOSITORY, "refs/tags/" + tag, plan["source"], "NIGHTLY_TAG_TOKEN")
    marker = f'<!-- lastdb-stable-candidate:v1 source={plan["source"]} version={plan["version"]} -->'
    try:
        release = api(f"repos/{REPOSITORY}/releases/tags/{tag}")
    except MetadataError as error:
        if error.http_status != 404:
            raise
        release = None
    if release is None:
        # Draft discovery is bounded; a failed upload is resumed without replacing bytes.
        rows = api(f"repos/{REPOSITORY}/releases?per_page=100")
        matches = [row for row in rows if row.get("tag_name") == tag]
        if len(matches) > 1:
            raise ValueError("The native candidate tag has ambiguous releases")
        release = matches[0] if matches else api(f"repos/{REPOSITORY}/releases", "POST", {
            "tag_name": tag, "name": "Qualified stable candidate " + plan["version"],
            "body": marker + "\n\n" + plan["run_url"], "draft": True,
            "prerelease": True, "make_latest": "false"})
    if (release.get("author", {}).get("login") != "github-actions[bot]"
            or marker not in release.get("body", "") or plan["run_url"] not in release.get("body", "")
            or release.get("prerelease") is not True):
        raise ValueError("The native candidate is not owned by this qualified workflow")
    paths = {path.name: path for path in bundles.iterdir()}
    paths.update({"stable-plan.json": Path(plan_path), "smoke.json": proof / "smoke.json"})
    if set(paths) != asset_names() | EXTRA_FILES:
        raise ValueError("The candidate transfer set differs from its contract")
    existing = {row["name"]: row for row in release.get("assets", [])}
    if set(existing) - set(paths):
        raise ValueError("The native candidate contains an unexpected asset")
    for name, path in paths.items():
        row = existing.get(name)
        if row and row.get("state") == "starter":
            api(f'repos/{REPOSITORY}/releases/assets/{row["id"]}', "DELETE")
            row = None
        checksum = digest(path)
        if row:
            if row.get("state") != "uploaded" or row.get("size") != path.stat().st_size or row.get("digest") != "sha256:" + checksum:
                raise ValueError("An immutable candidate asset differs from qualified bytes")
        else:
            run_with_rate_limit_retries(lambda p=path: _capture(
                ["gh", "release", "upload", tag, str(p), "--repo", REPOSITORY], timeout=300),
                "Native candidate upload")
    if release["draft"]:
        api(f'repos/{REPOSITORY}/releases/{release["id"]}', "PATCH", {"draft": False, "prerelease": True})
    return tag


def push_formula(plan, mac_hash, tag):
    from stable_publish import FORMULAS, formula_text
    from stable_plan import TAP, TARGET

    with tempfile.TemporaryDirectory(prefix="lastdb-tap-push-") as temporary:
        folder = Path(temporary) / "tap"
        parent = clone(TAP, folder)
        branch = "stable/" + plan["version"]
        for name in FORMULAS:
            path = folder / "Formula" / (name + ".rb")
            old = path.read_text()
            versions = re.findall(r'^\s*version "(\d+\.\d+\.\d+)"', old, re.M)
            if len(versions) != 1 or tuple(map(int, versions[0].split("."))) >= tuple(map(int, plan["version"].split("."))):
                raise ValueError("The qualified formula would not advance accepted tap main")
            url = f'https://github.com/{TAP}/releases/download/{plan["tag"]}/lastdb-{TARGET}.tar.gz'
            path.write_text(formula_text(name, plan["version"], url, mac_hash))
        message = (f'Promote smoke-tested LastDB {plan["version"]}\n\nLastDB-Publisher: v1\n'
                   f'Source: {plan["source"]}\nValidation: {plan["run_url"]}\nCandidate: {tag}\n')
        checked(["add", "Formula/lastdb.rb", "Formula/folddb.rb"], cwd=folder)
        checked(["-c", "user.name=github-actions[bot]", "-c",
                 "user.email=41898282+github-actions[bot]@users.noreply.github.com", "commit", "-m", message], cwd=folder)
        commit = checked(["rev-parse", "HEAD"], cwd=folder).strip()
        # A tag already exists before the receiver's release API call. PAT use is Git only.
        create_ref(TAP, "refs/tags/" + plan["tag"], parent, "STABLE_GIT_TOKEN", cwd=folder)
        current = read_ref(TAP, "refs/heads/" + branch)
        if current is not None:
            checked(["fetch", "origin", "refs/heads/" + branch], cwd=folder)
            existing_tree = checked(["rev-parse", "FETCH_HEAD^{tree}"], cwd=folder).strip()
            if (existing_tree != checked(["rev-parse", "HEAD^{tree}"], cwd=folder).strip()
                    or checked(["show", "-s", "--format=%B", "FETCH_HEAD"], cwd=folder).strip() != message.strip()):
                raise ValueError("The immutable formula branch differs from this qualified candidate")
            commit = current
        else:
            create_ref(TAP, "refs/heads/" + branch, commit, "STABLE_GIT_TOKEN", cwd=folder)
    compare = f"https://github.com/{TAP}/compare/main...{branch}"
    print("Qualified formula branch ready; an authorized operator creates and arms its normal PR: " + compare, flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write("## Waiting for the formula PR\n\n" + compare
                      + "\n\nCreate and arm the exact branch outside Actions; no org permission or PAT REST fallback is used.\n")
    return commit


def wait_for_tap(plan, mac_hash, hashes, deadline):
    from stable_publish import merged_promotion
    from stable_plan import TAP
    while time.monotonic() < deadline:
        promoted = merged_promotion(plan, mac_hash)
        if promoted is not None:
            result = api(f'repos/{TAP}/releases/tags/{plan["tag"]}')
            assets = {row["name"]: row for row in result.get("assets", [])}
            if result.get("draft") is False and result.get("prerelease") is False and set(assets) == set(hashes):
                if any(assets[name].get("digest") != "sha256:" + value for name, value in hashes.items()):
                    raise ValueError("The tap published different bytes from the qualified candidate")
                return promoted
        print("Waiting for tap-owned PR, qualification and stable promotion: " + plan["tag"], flush=True)
        time.sleep(min(30, max(0, deadline - time.monotonic())))
    raise RuntimeError("Tap publication incomplete: create/arm the exact formula PR and inspect the tap publisher run")


def cleanup_candidate(plan, tag):
    result = api(f"repos/{REPOSITORY}/releases/tags/{tag}")
    marker = f'<!-- lastdb-stable-candidate:v1 source={plan["source"]} version={plan["version"]} -->'
    if result.get("author", {}).get("login") != "github-actions[bot]" or marker not in result.get("body", ""):
        raise ValueError("Refuse to clean a candidate not owned by this workflow")
    api(f'repos/{REPOSITORY}/releases/{result["id"]}', "DELETE")
