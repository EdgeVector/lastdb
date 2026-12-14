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
from stable_tap import api, run_with_rate_limit_retries, _is_transient_api_error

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
        current = read_ref(TAP, "refs/heads/" + branch)
        tagged_parent = read_ref(TAP, "refs/tags/" + plan["tag"])
        message = (f'Promote smoke-tested LastDB {plan["version"]}\n\nLastDB-Publisher: v1\n'
                   f'Source: {plan["source"]}\nValidation: {plan["run_url"]}\nCandidate: {tag}\n')
        if current is not None:
            checked(["fetch", "origin", "refs/heads/" + branch], cwd=folder)
            if checked(["rev-parse", "FETCH_HEAD"], cwd=folder).strip() != current:
                raise ValueError("The formula branch changed while it was being read")
            parents = checked(["rev-list", "--parents", "-n", "1", current], cwd=folder).split()
            if len(parents) != 2 or tagged_parent != parents[1]:
                raise ValueError("The immutable formula branch differs from its original tagged parent")
            parent = parents[1]
            checked(["merge-base", "--is-ancestor", parent, "origin/main"], cwd=folder)
            changed = set(checked(["diff", "--name-only", parent, current], cwd=folder).splitlines())
            if (changed != {"Formula/lastdb.rb", "Formula/folddb.rb"}
                    or checked(["show", "-s", "--format=%B", current], cwd=folder).strip() != message.strip()):
                raise ValueError("The immutable formula branch differs from this qualified candidate")
        elif tagged_parent is not None:
            # A tag push may have succeeded before the branch push lost its reply.
            # Reconstruct from that original parent, never from a newer main tree.
            checked(["fetch", "origin", "refs/tags/" + plan["tag"]], cwd=folder)
            if checked(["rev-parse", "FETCH_HEAD^{commit}"], cwd=folder).strip() != tagged_parent:
                raise ValueError("The immutable formula parent tag changed while it was read")
            checked(["merge-base", "--is-ancestor", tagged_parent, "origin/main"], cwd=folder)
            parent = tagged_parent
        for name in FORMULAS:
            path = folder / "Formula" / (name + ".rb")
            old = path.read_text()
            versions = re.findall(r'^\s*version "(\d+\.\d+\.\d+)"', old, re.M)
            if len(versions) != 1 or tuple(map(int, versions[0].split("."))) >= tuple(map(int, plan["version"].split("."))):
                raise ValueError("The qualified formula would not advance accepted tap main")
            url = f'https://github.com/{TAP}/releases/download/{plan["tag"]}/lastdb-{TARGET}.tar.gz'
            expected = formula_text(name, plan["version"], url, mac_hash)
            if current is not None:
                mode = checked(["ls-tree", current, "--", "Formula/" + name + ".rb"], cwd=folder).split()[0]
                if mode != "100644" or checked(["show", current + ":Formula/" + name + ".rb"], cwd=folder) != expected:
                    raise ValueError("The saved formula differs from the exact qualified bytes")
        commit = current
        if current is None:
            checked(["checkout", "--detach", parent], cwd=folder)
            for name in FORMULAS:
                path = folder / "Formula" / (name + ".rb")
                path.write_text(formula_text(name, plan["version"], url, mac_hash))
            checked(["add", "Formula/lastdb.rb", "Formula/folddb.rb"], cwd=folder)
            checked(["-c", "user.name=github-actions[bot]", "-c",
                     "user.email=41898282+github-actions[bot]@users.noreply.github.com", "commit", "-m", message], cwd=folder)
            commit = checked(["rev-parse", "HEAD"], cwd=folder).strip()
            # The tag exists before the receiver's release API call. PAT use is Git only.
            create_ref(TAP, "refs/tags/" + plan["tag"], parent, "STABLE_GIT_TOKEN", cwd=folder)
            create_ref(TAP, "refs/heads/" + branch, commit, "STABLE_GIT_TOKEN", cwd=folder)
    compare = f"https://github.com/{TAP}/compare/main...{branch}"
    print("Qualified formula branch ready; waiting for tap publisher PR and promotion: " + compare, flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write("## Tap formula promotion started\n\n" + compare
                      + "\n\nThe tap-owned publisher verifies the candidate, opens and arms the formula PR, and promotes after normal Homebrew gates pass.\n")
    return commit


def failed_tap_publisher(plan):
    """Return the latest concluded failed/cancelled tap publisher run URL, else None."""
    from stable_plan import TAP
    branch = "stable/" + plan["version"]
    path = ".github/workflows/stable-publisher.yml"
    rows = api(f"repos/{TAP}/actions/workflows/stable-publisher.yml/runs"
               f"?branch={branch}&event=push&per_page=100").get("workflow_runs", [])
    candidates = [run for run in rows
                  if run.get("head_branch") == branch
                  and run.get("path") == path
                  and run.get("event") == "push"
                  and run.get("head_repository", {}).get("full_name") == TAP]
    if not candidates:
        return None
    latest = max(candidates, key=lambda item: item["id"])
    if latest.get("status") == "completed" and latest.get("conclusion") in ("failure", "cancelled"):
        return latest.get("html_url") or f"https://github.com/{TAP}/actions/runs/{latest['id']}"
    return None


def wait_for_tap(plan, mac_hash, hashes, deadline):
    from stable_publish import merged_promotion
    from stable_plan import TAP
    while time.monotonic() < deadline:
        try:
            failed = failed_tap_publisher(plan)
        except (MetadataError, RuntimeError) as error:
            if not _is_transient_api_error(error, deadline):
                raise
            print("Transient GitHub API failure during bounded stable publication wait", flush=True)
            time.sleep(min(30, max(0, deadline - time.monotonic())))
            continue
        if failed:
            raise RuntimeError("Tap publisher did not succeed: " + failed)
        try:
            promoted = merged_promotion(plan, mac_hash)
            if promoted is not None:
                result = api(f'repos/{TAP}/releases/tags/{plan["tag"]}')
                assets = {row["name"]: row for row in result.get("assets", [])}
                if result.get("draft") is False and result.get("prerelease") is False and set(assets) == set(hashes):
                    if any(assets[name].get("digest") != "sha256:" + value for name, value in hashes.items()):
                        raise ValueError("The tap published different bytes from the qualified candidate")
                    from stable_qualification import completed_qualification
                    if completed_qualification(plan, mac_hash, result):
                        return promoted
        except (MetadataError, RuntimeError) as error:
            if not _is_transient_api_error(error, deadline):
                raise
            print("Transient GitHub API failure during bounded stable publication wait", flush=True)
        print("Waiting for tap-owned PR, qualification and stable promotion: " + plan["tag"], flush=True)
        time.sleep(min(30, max(0, deadline - time.monotonic())))
    raise RuntimeError("Tap publication incomplete: create/arm the exact formula PR and inspect the tap publisher run")
