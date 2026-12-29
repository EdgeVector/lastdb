#!/usr/bin/env python3
"""Publish the Swift SDK release with a tag whose Package.swift has the checksum.

The release tag points to a commit that changes only Package.swift on top of
the source commit on main. Main itself is not modified.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

from write_package_checksum import sha256_file

ROOT = pathlib.Path(__file__).resolve().parents[2]
ASSET = "LastDBFFI.xcframework.zip"
CHECKSUM = re.compile(r'let releaseChecksum = "([0-9a-f]{64})"')


def run(*args: str, input_text: str | None = None, check: bool = True) -> str:
    result = subprocess.run(
        args,
        cwd=ROOT,
        input=input_text,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if check and result.returncode != 0:
        raise SystemExit(
            f"command failed: {' '.join(args)}\n{result.stderr.strip()}"
        )
    return result.stdout.strip() if result.returncode == 0 else ""


def api(repo: str, path: str, payload: dict | None = None) -> dict:
    args = ["gh", "api", f"repos/{repo}/{path}"]
    if payload is None:
        return json.loads(run(*args))
    args += ["--method", "POST", "--input", "-"]
    return json.loads(run(*args, input_text=json.dumps(payload)))


def output(name: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")
    print(f"{name}={value}")


def find_release(repo: str, tag: str) -> dict | None:
    # Listing includes drafts for a token with write access.
    page = 1
    while True:
        releases = api(repo, f"releases?per_page=100&page={page}")
        for release in releases:
            if release["tag_name"] == tag:
                return release
        if len(releases) < 100:
            return None
        page += 1


def tag_commit(tag: str) -> str | None:
    run("git", "fetch", "origin", f"+refs/tags/{tag}:refs/tags/{tag}", check=False)
    result = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}"],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
    )
    return result.stdout.strip() if result.returncode == 0 else None


def verify_published(tag: str) -> str:
    commit = tag_commit(tag)
    if not commit:
        raise SystemExit(f"release {tag} has no tag")
    manifest = run("git", "show", f"{commit}:Package.swift")
    match = CHECKSUM.search(manifest)
    if not match:
        raise SystemExit(f"{tag}: Package.swift has no release checksum")
    with tempfile.TemporaryDirectory(prefix="lastdb-swift-release-") as temp:
        repo = os.environ["GITHUB_REPOSITORY"]
        run(
            "gh", "release", "download", tag, "--repo", repo,
            "--pattern", ASSET, "--dir", temp,
        )
        actual = sha256_file(pathlib.Path(temp) / ASSET)
    if actual != match.group(1):
        raise SystemExit(
            f"{tag}: published archive checksum {actual} differs from "
            f"Package.swift checksum {match.group(1)}"
        )
    return commit


def ensure_version_tag(repo: str, version: str, commit: str) -> None:
    """Give the release commit a second tag, the plain version number.

    Swift Package Manager reads a version only from a tag such as `0.1.18`, and a
    package that itself has a version may depend only on packages that have one.
    """
    current = tag_commit(version)
    if current is None:
        api(repo, "git/refs", {"ref": f"refs/tags/{version}", "sha": commit})
        print(f"Created version tag {version} at {commit}")
    elif current != commit:
        raise SystemExit(f"tag {version} points to {current}, not to {commit}")


def create_release_commit(repo: str, source: str, version: str, manifest: str) -> str:
    current = run("git", "show", f"{source}:Package.swift")
    if current == manifest.strip():
        return source
    parent = api(repo, f"git/commits/{source}")
    tree = api(
        repo,
        "git/trees",
        {
            "base_tree": parent["tree"]["sha"],
            "tree": [
                {
                    "path": "Package.swift",
                    "mode": "100644",
                    "type": "blob",
                    "content": manifest,
                }
            ],
        },
    )
    commit = api(
        repo,
        "git/commits",
        {
            "message": f"Swift SDK {version}: record LastDBFFI release checksum",
            "tree": tree["sha"],
            "parents": [source],
        },
    )
    return commit["sha"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=pathlib.Path)
    args = parser.parse_args()

    repo = os.environ["GITHUB_REPOSITORY"]
    source = os.environ["GITHUB_SHA"]
    version = (ROOT / "swift" / "VERSION").read_text(encoding="utf-8").strip()
    tag = f"swift-v{version}"
    archive = args.artifacts / ASSET
    sums = args.artifacts / "SHA256SUMS"

    run("git", "fetch", "origin", "main")
    run("git", "merge-base", "--is-ancestor", source, "origin/main")

    existing = find_release(repo, tag)
    if existing and not existing["draft"]:
        print(f"Release {tag} already exists; verifying its existing assets")
        commit = verify_published(tag)
        ensure_version_tag(repo, version, commit)
        output("release_commit", commit)
        return 0

    expected = (sums.read_text(encoding="utf-8").split() or [""])[0]
    actual = sha256_file(archive)
    if actual != expected:
        raise SystemExit("release archive does not match SHA256SUMS")

    run(sys.executable, str(ROOT / "scripts/swift/write_package_checksum.py"), str(archive))
    manifest = (ROOT / "Package.swift").read_text(encoding="utf-8")

    commit = tag_commit(tag)
    if commit:
        tagged = run("git", "show", f"{commit}:Package.swift")
        if tagged != manifest.strip():
            raise SystemExit(
                f"tag {tag} already exists with a different Package.swift; "
                "publish a new Swift SDK version"
            )
        # The existing tag must describe the same source.
        parent = run("git", "rev-parse", f"{commit}^") if commit != source else source
        if commit != source and parent != source:
            raise SystemExit(f"tag {tag} points to a different source commit")
    else:
        commit = create_release_commit(repo, source, version, manifest)
        api(repo, "git/refs", {"ref": f"refs/tags/{tag}", "sha": commit})
        # gh release create --verify-tag needs the new tag locally.
        run("git", "fetch", "origin", f"refs/tags/{tag}:refs/tags/{tag}")

    # Before the release is public, so that whoever sees the release can use the version.
    ensure_version_tag(repo, version, commit)

    if existing:
        # Resume a draft left by an interrupted run. Draft assets are not public.
        run("gh", "release", "delete", tag, "--repo", repo, "--yes")

    notes = (
        "LastDBFFI.xcframework for iOS 17+ (device + simulator) and macOS 14+ "
        f"(Apple Silicon). Add the package at version `{version}` and import LastDB. "
        f"See swift/README.md.\n\nSHA-256: `{actual}`"
    )
    run(
        "gh", "release", "create", tag,
        str(archive), str(sums),
        "--repo", repo,
        "--title", f"LastDB Swift SDK {version}",
        "--notes", notes,
        "--latest=false",
        "--verify-tag",
        "--draft",
    )
    run("gh", "release", "edit", tag, "--repo", repo, "--draft=false", "--latest=false")
    output("release_commit", verify_published(tag))

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(f"Published `{tag}` at `{commit}`.\n\nSHA-256: `{actual}`\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
