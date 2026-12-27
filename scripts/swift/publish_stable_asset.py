#!/usr/bin/env python3
"""Host the Swift XCFramework of a stable LastDB release on EdgeVector/lastdb.

Stable daemon releases live in the Homebrew repository. This creates the
matching vX.Y.Z release here, at the exact source commit, to host the Swift
binary once. Existing archives are reused on retries.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from write_package_checksum import sha256_file

ROOT = Path(__file__).resolve().parents[2]
REPO = "EdgeVector/lastdb"
ASSET = "LastDBFFI.xcframework.zip"
SUMS = "SHA256SUMS"


def run(*args: str, payload: dict | None = None) -> str:
    result = subprocess.run(
        args,
        cwd=ROOT,
        input=json.dumps(payload) if payload is not None else None,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode:
        raise SystemExit(f"command failed: {' '.join(args)}\n{result.stderr.strip()}")
    return result.stdout.strip()


def api(path: str, method: str = "GET", payload: dict | None = None, missing_ok: bool = False):
    args = ["gh", "api", "--method", method, f"repos/{REPO}/{path}"]
    if payload is not None:
        args += ["--input", "-"]
    result = subprocess.run(
        args,
        cwd=ROOT,
        input=json.dumps(payload) if payload is not None else None,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode:
        if missing_ok and re.search(r"HTTP 404\b", result.stderr):
            return None
        raise SystemExit(f"{method} {path} failed: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else None


class Release:
    def __init__(self, version: str, source: str):
        if not re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", version):
            raise SystemExit(f"invalid stable version: {version!r}")
        if not re.fullmatch(r"[0-9a-f]{40}", source):
            raise SystemExit("source must be a full commit SHA")
        self.version = version
        self.source = source
        self.tag = f"v{version}"
        self.marker = f"<!-- lastdb-stable-swift:v1 source={source} version={version} -->"

    def tag_source(self) -> str | None:
        ref = api(f"git/ref/tags/{self.tag}", missing_ok=True)
        if ref is None:
            return None
        obj = ref["object"]
        for _ in range(5):
            if obj["type"] == "commit":
                return obj["sha"]
            if obj["type"] != "tag":
                break
            obj = api(f"git/tags/{obj['sha']}")["object"]
        raise SystemExit(f"tag {self.tag} does not point to a commit")

    def find(self) -> dict | None:
        tagged = self.tag_source()
        if tagged is not None and tagged != self.source:
            raise SystemExit(f"tag {self.tag} points to {tagged}, expected {self.source}")
        release = api(f"releases/tags/{self.tag}", missing_ok=True)
        if release is None:
            # The by-tag endpoint does not return draft releases.
            page = 1
            while True:
                rows = api(f"releases?per_page=100&page={page}")
                matches = [row for row in rows if row["tag_name"] == self.tag]
                if len(matches) > 1:
                    raise SystemExit(f"multiple releases for {self.tag}")
                if matches:
                    release = matches[0]
                    break
                if len(rows) < 100:
                    break
                page += 1
        if release is not None:
            if self.marker not in (release.get("body") or ""):
                raise SystemExit(f"release {self.tag} belongs to another publisher or source")
            if tagged is None and not release["draft"]:
                raise SystemExit(f"published release {self.tag} has no tag")
        return release


def download(release: Release, name: str, directory: Path) -> Path:
    run("gh", "release", "download", release.tag, "--repo", REPO,
        "--pattern", name, "--dir", str(directory), "--clobber")
    return directory / name


def reuse(release: Release, existing: dict | None, out: Path) -> bool:
    """Replace the local archive with an already uploaded one, if present."""
    if existing is None:
        return False
    assets = {row["name"]: row for row in existing.get("assets", [])}
    archive = assets.get(ASSET)
    if archive is None or archive.get("state") == "starter":
        if not existing["draft"]:
            raise SystemExit(f"published release {release.tag} has no {ASSET}")
        return False
    path = download(release, ASSET, out)
    checksum = sha256_file(path)
    digest = archive.get("digest")
    if digest and digest != f"sha256:{checksum}":
        raise SystemExit(f"downloaded {ASSET} differs from the release asset digest")
    sums = assets.get(SUMS)
    if sums is not None and sums.get("state") != "starter":
        recorded = download(release, SUMS, out).read_text(encoding="utf-8").split()
        if recorded != [checksum, ASSET]:
            raise SystemExit(f"{release.tag}: {SUMS} does not match {ASSET}")
    (out / SUMS).write_text(f"{checksum}  {ASSET}\n", encoding="utf-8")
    print(f"Reusing {ASSET} from {release.tag}")
    return True


def ensure_tag(release: Release) -> None:
    if release.tag_source() is not None:
        return
    # The stable workflow already uses this credential for tags on older source commits.
    if os.environ.get("NIGHTLY_TAG_TOKEN"):
        sys.path.insert(0, str(ROOT / "scripts" / "release"))
        from git_refs import create_ref

        create_ref(REPO, f"refs/tags/{release.tag}", release.source, "NIGHTLY_TAG_TOKEN")
    else:
        api("git/refs", "POST", {"ref": f"refs/tags/{release.tag}", "sha": release.source})
    if release.tag_source() != release.source:
        raise SystemExit(f"tag {release.tag} does not point to {release.source}")


def upload(release: Release, existing: dict, name: str, path: Path) -> None:
    assets = {row["name"]: row for row in existing.get("assets", [])}
    asset = assets.get(name)
    if asset is not None and asset.get("state") == "starter":
        api(f"releases/assets/{asset['id']}", "DELETE")
        asset = None
    if asset is not None:
        return
    run("gh", "release", "upload", release.tag, str(path), "--repo", REPO)


def publish(release: Release, out: Path) -> str:
    archive = out / ASSET
    sums = out / SUMS
    checksum = sha256_file(archive)
    if sums.read_text(encoding="utf-8").split() != [checksum, ASSET]:
        raise SystemExit(f"{ASSET} does not match {SUMS}")
    existing = release.find()
    ensure_tag(release)
    if existing is None:
        existing = api("releases", "POST", {
            "tag_name": release.tag,
            "target_commitish": release.source,
            "name": f"LastDB {release.version} Swift SDK",
            "body": (
                f"{release.marker}\n\nSwift SDK binary for LastDB {release.version}. "
                f"Source: `{release.source}`.\n\nSHA-256: `{checksum}`"
            ),
            "draft": True,
            "prerelease": False,
            "make_latest": "false",
        })
    assets = {row["name"]: row for row in existing.get("assets", [])}
    for name in (ASSET, SUMS):
        asset = assets.get(name)
        if asset is not None and asset.get("state") != "starter":
            with tempfile.TemporaryDirectory(prefix="lastdb-stable-swift-") as temporary:
                remote = download(release, name, Path(temporary))
                if sha256_file(remote) != sha256_file(out / name):
                    raise SystemExit(f"{release.tag}: existing {name} differs; refusing to replace it")
        upload(release, existing, name, out / name)
    if existing["draft"]:
        api(f"releases/{existing['id']}", "PATCH", {"draft": False, "make_latest": "false"})
    published = api(f"releases/tags/{release.tag}")
    if published["draft"]:
        raise SystemExit(f"release {release.tag} is still a draft")
    with tempfile.TemporaryDirectory(prefix="lastdb-stable-swift-") as temporary:
        remote = download(release, ASSET, Path(temporary))
        if sha256_file(remote) != checksum:
            raise SystemExit(f"{release.tag}: published archive checksum differs")
    print(f"Published {ASSET} to {REPO} release {release.tag}")
    return checksum


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("reuse", "publish"))
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    release = Release(os.environ["VERSION"], os.environ["SOURCE"])
    if run("git", "rev-parse", "HEAD") != release.source:
        raise SystemExit("checkout does not match the stable release source")
    if args.action == "reuse":
        args.artifacts.mkdir(parents=True, exist_ok=True)
        reuse(release, release.find(), args.artifacts)
    else:
        checksum = publish(release, args.artifacts)
        output = os.environ.get("GITHUB_OUTPUT")
        if output:
            with open(output, "a", encoding="utf-8") as handle:
                handle.write(f"zip_sha256={checksum}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
