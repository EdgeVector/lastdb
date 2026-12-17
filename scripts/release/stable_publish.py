#!/usr/bin/env python3
"""Promote smoke-tested bytes through the Homebrew repository's ordinary PR gates."""

from __future__ import annotations

import argparse
import base64
from datetime import datetime
import json
import os
from pathlib import Path
import re
import time

from nightly_package import TARGETS, digest, document, validate_bundle
from nightly_gates import wait_gates
from nightly_plan import MetadataError, _capture
from stable_plan import TAP, TARGET, api, load
from stable_tap import (HOMEBREW_POLL_SECONDS, _failed_tap_gates, _is_transient_api_error,
                              arm_tap_pr_auto_merge, open_tap_pr, rate_limit_deadline,
                              retry_rate_limits_for, run_with_rate_limit_retries,
                              tap_release_for_tag, upload_tap_asset, tap_gates_pass)

# The formulas are written whole from these templates, so the tap never keeps a
# service block, a service wrapper or an OpenSSL dependency (design
# design-lastdb-upgrade-20261127, section 11; both binaries link only system
# libraries). Homebrew is a second way to install: after `lastdb service install`
# the node updates itself with `lastdb upgrade`.
FORMULA_BODY = """  desc "@DESC@"
  homepage "https://lastdb.com"
  # Apple Silicon macOS only (Tom, 2026-11-29): the release pipeline builds
  # only aarch64-apple-darwin. Keep url/sha256 at the top level so `brew tap`
  # and `brew info` load cleanly on every platform, while `depends_on` refuses
  # Intel Macs and Linux with Homebrew's native architecture/OS errors.
  url "@URL@"
  version "@VERSION@"
  sha256 "@SHA@"
  license "Apache-2.0"

  depends_on arch: :arm64
  depends_on :macos

  conflicts_with "edgevector/@OTHER@/@OTHER@",
                 because: "both formulas install lastdb, lastdbd, and the folddb compatibility command"

  def install
    bin.install "lastdb"
    bin.install "lastdbd"

    # Back-compat: keep the old `folddb` command name working for anyone
    # migrating from `edgevector/folddb/folddb`.
    bin.install_symlink "lastdb" => "folddb"
  end

  def caveats
    <<~EOS
      Already running LastDB 0.23? Keep that service and its backup.
      Moving to the new storage format requires a separate, verified copy.
      Read https://github.com/EdgeVector/lastdb/tree/main/scripts/one-time
      before changing an existing installation.

      For a new installation, set LastDB up as a login service:
           lastdb setup --non-interactive --json

      See compatible apps with lastdb app list. Pick a name from the first column. For example:
           lastdb setup --app lastsecrets --non-interactive --json

      If LastDB already runs through `brew services`, stop that job first.
      This formula has no service block. The home and its data stay:
           brew services stop lastdb
           lastdb setup --non-interactive --json
      After that, do not use `brew services` for LastDB.

      After that, LastDB updates itself. Check for an update, or install one
      now, with:
           lastdb upgrade --check
           lastdb upgrade

      `brew upgrade @NAME@` only refreshes the installer copy in the Homebrew
      Cellar. It does not restart or replace the running service. Run
      `lastdb status` to see the running version and the upgrade state.

      Keep your recovery phrase safe. Use `lastdb cloud --help` in the
      installed lastdb CLI to connect to LastDB Cloud and restore into a fresh
      home (`lastdb cloud connect`, `lastdb cloud restore`).

      The old `folddb` command name still works (symlinked to `lastdb`).
      If you have the old `edgevector/folddb/folddb` formula installed,
      uninstall it first; both formulas own the same command names:
           brew uninstall edgevector/folddb/folddb
           brew install edgevector/lastdb/lastdb

      This formula ships LastDB Mini only: `lastdbd` + `lastdb` over the owner
      Unix socket. There is no web UI or full-node HTTP server.
    EOS
  end
end
"""

FORMULAS = {
    "lastdb": ("Lastdb", "LastDB Mini local-first database daemon", "folddb",
               "# frozen_string_literal: true\n\n# Homebrew formula for the LastDB release artifacts.\n"),
    "folddb": ("Folddb", "LastDB Mini local-first database daemon (renamed to lastdb)", "lastdb",
               "# Back-compat alias of the `lastdb` formula. FoldDB was renamed to LastDB\n"
               "# (2026-06-20); new installs should use `brew install edgevector/lastdb/lastdb`.\n"),
}


def formula_text(name, version, url, sha):
    klass, desc, other, head = FORMULAS[name]
    body = (FORMULA_BODY.replace("@DESC@", desc).replace("@VERSION@", version).replace("@URL@", url)
            .replace("@SHA@", sha).replace("@OTHER@", other).replace("@NAME@", name))
    return head + "class " + klass + " < Formula\n" + body


def smoke(folder, plan):
    """The smoke test of the shipped bundle passed for this exact plan (Tom, 2026-11-29: a smoke
    test, not a timed window, gates the release)."""
    result = document(folder / "smoke.json")
    checks = ("bundle", "signature", "health", "keyed_read", "range_read", "update",
              "clean_restart", "crash_recovery", "app_contract", "clean_stop")
    if (not plan["publish"] or result.get("schema") != "lastdb.stable.smoke.v1"
            or result.get("source") != plan["source"] or result.get("version") != plan["version"]
            or result.get("run_url") != plan["run_url"] or result.get("target") != TARGET
            or type(result.get("app_api_version")) is not int or result["app_api_version"] < 1
            or result.get("passed") is not True
            or result.get("signing") != "developer-id" or result.get("notarized") is not True
            or any(result.get("checks", {}).get(key) is not True for key in checks)
            or any(result.get(key) is not True for key in ("daemon_stopped", "home_removed"))):
        raise ValueError("The release smoke test is incomplete")
    return result


def provenance(folder, proof, plan):
    expected = {f'stable-plan-{os.environ["GITHUB_RUN_ID"]}',
                f'stable-smoke-{os.environ["GITHUB_RUN_ID"]}',
                *(f'stable-bundles-{os.environ["GITHUB_RUN_ID"]}-{target}' for target in TARGETS)}
    rows = api(f'repos/EdgeVector/lastdb/actions/runs/{os.environ["GITHUB_RUN_ID"]}/artifacts?per_page=100')
    retained = [row for row in rows["artifacts"] if row["name"] in expected]
    if len(retained) != len(expected) or {row["name"] for row in retained} != expected:
        raise ValueError("Release artifact uploads are incomplete")
    for row in retained:
        if (row["expired"] or row["size_in_bytes"] <= 0
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", row.get("digest", ""))
                or datetime.fromisoformat(row["expires_at"].replace("Z", "+00:00")) <= datetime.now().astimezone()):
            raise ValueError("Release artifact retention or digest is invalid")
    for path in [*sorted(folder.iterdir()), proof / "smoke.json"]:
        _capture(["gh", "attestation", "verify", str(path), "--repo", "EdgeVector/lastdb",
                  "--signer-workflow", "EdgeVector/lastdb/.github/workflows/stable-release.yml",
                  "--signer-digest", plan["source"], "--source-digest", plan["source"],
                  "--source-ref", "refs/heads/main", "--deny-self-hosted-runners"], timeout=180)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        stream.write("Verified retained CI artifacts for source " + plan["source"] + "\n\n")
        for row in retained:
            stream.write(f'- [{row["name"]}]({row["archive_download_url"]}) — {row["digest"]}; expires {row["expires_at"]}\n')


def merged_promotion(plan, mac_hash):
    rows = api(f'repos/{TAP}/pulls?state=closed&head=EdgeVector:stable/{plan["version"]}&per_page=100')
    matches = [row for row in rows
               if row.get("head", {}).get("repo", {}).get("full_name") == TAP
               and row.get("base", {}).get("repo", {}).get("full_name") == TAP
               and row.get("base", {}).get("ref") == "main"
               and "Source: " + plan["source"] in row.get("body", "")
               and "Validation: " + plan["run_url"] in row.get("body", "")]
    if not matches:
        return None
    if len(matches) != 1:
        raise ValueError("The stable promotion has ambiguous merged PRs")
    if not matches[0].get("merged_at"):
        raise RuntimeError("The exact stable formula PR closed without merging: " + matches[0]["html_url"])
    url = f'https://github.com/{TAP}/releases/download/{plan["tag"]}/lastdb-{TARGET}.tar.gz'
    for name in ("lastdb", "folddb"):
        row = api(f"repos/{TAP}/contents/Formula/{name}.rb?ref=main")
        text = base64.b64decode(row["content"]).decode()
        for field, expected in (("version", plan["version"]), ("url", url), ("sha256", mac_hash)):
            values = re.findall(rf'^\s*{field} "([^"]+)"', text, re.M)
            if values != [expected]:
                raise ValueError("The merged formula differs from the smoke-tested release")
        if "service do" in text or "openssl@3" in text or "lastdbd-service" in text:
            raise ValueError("The merged formula still carries the old service or OpenSSL parts")
    return matches[0]


def release(plan, folder, hashes, proof):
    marker = f'<!-- lastdb-stable:v1 source={plan["source"]} version={plan["version"]} -->'
    result = tap_release_for_tag(plan["tag"])
    if result is not None:
        if marker not in result.get("body", ""):
            raise ValueError("The release tag belongs to another publisher or source")
    else:
        result = api(f"repos/{TAP}/releases", "POST", {
            "tag_name": plan["tag"], "name": "LastDB " + plan["version"], "draft": True,
            "prerelease": True, "body": marker + "\n\nThe shipped Apple silicon bundle passed the release smoke test in CI.\n\n"
            + f'Home format {proof["home_format"]}, API {proof["api_version"]} (owner), '
            + f'app API {proof["app_api_version"]}.\n\n'
            + 'For 0.23 installations, keep your running service and backups. '
            + 'Moving to the new format requires a [one-time copy]'
            + f'(https://github.com/EdgeVector/lastdb/tree/{plan["source"]}/scripts/one-time). '
            + 'The updater refuses an incompatible home and leaves it in place.\n\n'
            + plan["run_url"]})
    # Existing uploaded assets are immutable, including on retry. Never --clobber.
    assets = result.get("assets", [])
    if {row["name"] for row in assets} - set(hashes):
        raise ValueError("The release contains unexpected assets")
    existing = {}
    for row in assets:
        if row.get("state") == "starter":
            api(f'repos/{TAP}/releases/assets/{row["id"]}', "DELETE")
        else:
            existing[row["name"]] = row
    for name, checksum in hashes.items():
        row = existing.get(name)
        if row:
            if (row.get("state") != "uploaded" or row.get("digest") != "sha256:" + checksum
                    or row.get("size") != (folder / name).stat().st_size):
                raise ValueError("An existing release asset differs from the smoke-tested bytes")
        else:
            upload_tap_asset(result["id"], plan["tag"], folder / name, checksum)
    # A prerelease exposes the exact assets for Homebrew's normal PR checks.
    # It becomes stable only after that PR has actually merged.
    if result["draft"]:
        api(f'repos/{TAP}/releases/{result["id"]}', "PATCH", {"draft": False, "prerelease": True})
    return result


def tap_pr(plan, commit, deadline=None):
    branch = "stable/" + plan["version"]
    if deadline is None:
        deadline = rate_limit_deadline()
    if deadline is None:
        deadline = time.monotonic() + HOMEBREW_POLL_SECONDS
    compare = f"https://github.com/{TAP}/compare/main...{branch}"
    announced = False
    open_attempts = 0
    arm_attempts = 0
    while time.monotonic() < deadline:
        try:
            matches = api(f"repos/{TAP}/pulls?state=all&head=EdgeVector:{branch}&per_page=100")
            if len(matches) > 1:
                raise ValueError("The immutable formula branch has ambiguous PRs")
            if not matches:
                if open_attempts < 3 and os.environ.get("GITHUB_REPOSITORY") == TAP and os.environ.get("TAP_PR_TOKEN", "").strip():
                    open_attempts += 1
                    created = open_tap_pr(plan, commit)
                    if created is not None:
                        open_attempts = 3
                        print("Opened Homebrew formula PR: " + created["html_url"], flush=True)
                        continue
                if not announced:
                    print("waiting-for-PR: an authorized operator creates and arms " + compare, flush=True)
                    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                        summary.write("## Waiting for the exact formula PR\n\n" + compare
                                      + "\n\nCreate and arm this branch outside Actions when TAP_PR_TOKEN is unavailable.\n")
                    announced = True
                time.sleep(min(30, max(0.0, deadline - time.monotonic())))
                continue
            current = matches[0]
            if (current["head"]["sha"] != commit or current["base"]["ref"] != "main"
                    or current.get("head", {}).get("repo", {}).get("full_name") != TAP
                    or current.get("base", {}).get("repo", {}).get("full_name") != TAP
                    or "Source: " + plan["source"] not in current.get("body", "")
                    or "Validation: " + plan["run_url"] not in current.get("body", "")):
                raise ValueError("The formula PR does not match this qualified branch/source/run")
            if current.get("merged_at") and tap_gates_pass(commit):
                return current
            if current["state"] != "open" and not current.get("merged_at"):
                raise RuntimeError("The stable formula PR closed without merging")
            if current["state"] == "open" and not current.get("auto_merge") and arm_attempts < 5:
                arm_attempts += 1
                if arm_tap_pr_auto_merge(current, commit):
                    print("Armed squash auto-merge on Homebrew formula PR: " + current["html_url"], flush=True)
                    arm_attempts = 5
            failed = _failed_tap_gates(commit)
        except (MetadataError, RuntimeError) as error:
            if not _is_transient_api_error(error, deadline):
                raise
            print(f"Transient GitHub API error polling Homebrew PR, will retry: {error}", flush=True)
            time.sleep(min(30, max(0.0, deadline - time.monotonic())))
            continue
        if failed:
            raise RuntimeError(f'Homebrew PR gates failed for {current["html_url"]}: ' + "; ".join(failed))
        print("Waiting for normal Homebrew PR gates: " + current["html_url"], flush=True)
        time.sleep(min(30, max(0.0, deadline - time.monotonic())))
    raise RuntimeError("Stable promotion incomplete: create/arm the exact formula PR and inspect its normal qualification gates: " + compare)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--bundles", type=Path, required=True)
    parser.add_argument("--proof", type=Path, required=True)
    args = parser.parse_args()
    plan = load(args.plan)
    if os.environ.get("GITHUB_REF") != "refs/heads/main" or os.environ.get("GITHUB_EVENT_NAME") == "pull_request":
        raise ValueError("Untrusted release invocation")
    from stable_candidate import (WAIT_SECONDS, prepare, publish_candidate,
                                  push_formula, wait_for_tap)
    publish_deadline = retry_rate_limits_for(WAIT_SECONDS)
    proof = smoke(args.proof, plan)
    expected = {f"lastdb-{target}{suffix}" for target in TARGETS
                for suffix in (".tar.gz", ".manifest.json", ".proof.json")}
    if {path.name for path in args.bundles.iterdir()} != expected:
        raise ValueError("The downloaded bundle set differs from the fixed native asset set")
    if proof["bundle_sha256"] != digest(args.bundles / f"lastdb-{TARGET}.tar.gz"):
        raise ValueError("The smoke test belongs to different executable bytes")
    for target in TARGETS:
        native = validate_bundle(args.bundles, target, plan)
        if native["proof"]["api_version"] != proof["api_version"]:
            raise ValueError("The native packages report different interfaces")
    provenance(args.bundles, args.proof, plan)
    run_with_rate_limit_retries(lambda: wait_gates(plan, wait_seconds=0), "GitHub release gates")
    hashes = prepare(plan, args.plan, args.bundles, args.proof, proof)
    mac_hash = hashes[f"lastdb-{TARGET}.tar.gz"]
    # A retry after the formula branch auto-deletes reuses its exact merged PR.
    # The immutable transfer release remains available for tap manual recovery.
    if merged_promotion(plan, mac_hash) is None:
        candidate = publish_candidate(plan, args.plan, args.bundles, args.proof)
        push_formula(plan, mac_hash, candidate)
    pr = wait_for_tap(plan, mac_hash, hashes, publish_deadline)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        stream.write(f'Published stable {plan["tag"]} after a {proof["duration_seconds"]} s smoke test.\n\n{pr["html_url"]}\n\n{plan["run_url"]}\n')


if __name__ == "__main__":
    main()
