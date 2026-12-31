"""Build a list entry from a published release. Used by node_list.py."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

from nightly_package import MAX_FILE, open_executable_pair
from nightly_plan import MetadataError, REPOSITORY
from node_list_rules import (HEX40, HEX64, ListError, check_entry, fmt, is_int, now_utc,
                             parse_time)
from stable_plan import TARGET
from stable_qualification import completed_qualification

REPOS = {"nightly": "EdgeVector/lastdb", "stable": "EdgeVector/homebrew-lastdb"}
SIGNER_WORKFLOWS = {
    "nightly": f"{REPOSITORY}/.github/workflows/nightly-release.yml",
    "stable": f"{REPOSITORY}/.github/workflows/stable-release.yml",
}
MAX_MANIFEST = 1024 ** 2
ROLLOUT_START = {"nightly": 100, "stable": 10}
NIGHTLY_TAG = re.compile(r"nightly-\d{8}-[0-9a-f]{9}\Z")
STABLE_TAG = re.compile(r"v\d+\.\d+\.\d+\Z")


def gh_json(path):
    done = subprocess.run(["gh", "api", path], check=True, capture_output=True, text=True, timeout=120)
    return json.loads(done.stdout)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def channel_of_tag(tag):
    if NIGHTLY_TAG.fullmatch(tag):
        return "nightly"
    if STABLE_TAG.fullmatch(tag):
        return "stable"
    raise ListError(f"Tag {tag!r} is neither a nightly nor a stable release tag")


def find_release(args):
    if args.tag:
        channel = channel_of_tag(args.tag)
        release = gh_json(f"repos/{REPOS[channel]}/releases/tags/{args.tag}")
        return channel, release
    channel = args.latest
    pattern = NIGHTLY_TAG if channel == "nightly" else STABLE_TAG
    candidates = []
    for page in range(1, 11):
        rows = gh_json(f"repos/{REPOS[channel]}/releases?per_page=100&page={page}")
        if not isinstance(rows, list) or len(rows) > 100:
            raise ListError(f"The {channel} release listing exceeded its page bound")
        candidates.extend(
            row for row in rows
            if isinstance(row, dict)
            and not row.get("draft")
            and (channel != "stable" or not row.get("prerelease"))
            and (channel != "nightly" or row.get("prerelease"))
            and pattern.fullmatch(row.get("tag_name", ""))
            and (not args.expected_source or channel != "nightly"
                 or row["tag_name"].endswith("-" + args.expected_source[:9]))
            and row.get("published_at")
        )
        if candidates or len(rows) < 100:
            break
    if not candidates:
        raise ListError(f"No published {channel} release was found")
    return channel, max(candidates, key=lambda row: row["published_at"])


def _download_asset(repo: str, tag: str, name: str, folder: Path, max_bytes: int, timeout: int) -> Path:
    subprocess.run(
        ["gh", "release", "download", tag, "--repo", repo, "--pattern", name, "--dir", str(folder)],
        check=True, capture_output=True, text=True, timeout=timeout,
    )
    path = folder / name
    if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= max_bytes:
        raise ListError(f"{name} is missing, a symlink, or outside its size bound")
    return path


def _verify_attestation(path: Path, channel: str, source_oid: str) -> None:
    subprocess.run(
        [
            "gh", "attestation", "verify", str(path),
            "--repo", REPOSITORY,
            "--signer-workflow", SIGNER_WORKFLOWS[channel],
            "--signer-digest", source_oid,
            "--source-digest", source_oid,
            "--source-ref", "refs/heads/main",
            "--deny-self-hosted-runners",
        ],
        check=True, capture_output=True, text=True, timeout=180,
    )


def _verify_archive_binaries(archive_path: Path, expected_binaries: dict[str, dict]) -> None:
    try:
        with open_executable_pair(archive_path) as (archive, members):
            for member in members:
                item = expected_binaries[member.name]
                exp_sha = str(item.get("sha256", ""))
                exp_size = item.get("size")
                if not HEX64.fullmatch(exp_sha) or not is_int(exp_size) or exp_size <= 0:
                    raise ListError(f"Manifest binary entry for {member.name} has invalid sha256 or size")
                if member.size != exp_size or member.mode != 0o755:
                    raise ListError(f"Archive binary {member.name} differs from manifest size or mode")
                extracted = archive.extractfile(member)
                if extracted is None:
                    raise ListError(f"Archive binary {member.name} could not be read")
                with extracted:
                    stream_hash = hashlib.sha256()
                    for chunk in iter(lambda: extracted.read(1024 * 1024), b""):
                        stream_hash.update(chunk)
                    if stream_hash.hexdigest() != exp_sha:
                        raise ListError(f"Archive binary {member.name} SHA-256 differs from its manifest")
    except ValueError as error:
        raise ListError(str(error)) from error


def _verify_release_provenance(channel: str, tag: str, release: dict, manifest: dict, manifests: dict) -> None:
    source_oid = manifest["source_git_oid"]
    version = manifest["version"]
    body = release.get("body") or ""
    if channel == "stable":
        marker = f"<!-- lastdb-stable:v1 source={source_oid} version={version} -->"
        if tag != f"v{version}" or marker not in body:
            raise ListError(f"Stable release {tag} lacks its immutable publisher marker")
        # The tap qualifies the one archive its formula installs, for the whole release. Every other
        # target of the release is bound to the same source and version by its own attested manifest.
        formula = manifests.get(TARGET)
        if formula is None or formula.get("version") != version:
            raise ListError(f"Stable release {tag} lacks the {TARGET} archive of its formula")
        try:
            qualified = completed_qualification(
                {"tag": tag, "version": version, "source": source_oid}, formula["artifact"]["sha256"], release)
        except (ValueError, MetadataError) as error:
            raise ListError(f"Stable release {tag} failed Tap qualification verification: {error}") from error
        if not qualified:
            raise ListError(f"Stable release {tag} lacks a verified Tap qualification receipt")
    else:
        marker = f"<!-- lastdb-nightly:v1 workflow={SIGNER_WORKFLOWS['nightly']} source={source_oid} tag={tag} -->"
        if marker not in body:
            raise ListError(f"Nightly release {tag} lacks its immutable workflow marker")


def verified_scope(channel, repo, release, expected_source=None, expected_dev_only=None):
    """Verify every target's scope before any environment is read or written."""
    tag = release["tag_name"]
    if release.get("author", {}).get("login") != "github-actions[bot]":
        raise ListError(f"Release {tag} was not authored by github-actions[bot]")
    if release.get("draft"):
        raise ListError(f"Release {tag} is a draft")
    if channel == "stable" and release.get("prerelease"):
        raise ListError(f"Stable release {tag} is still a prerelease")
    if channel == "nightly" and not release.get("prerelease"):
        raise ListError(f"Nightly release {tag} is not a prerelease")
    assets = release.get("assets", [])
    manifests = {}
    source = scope = None
    with tempfile.TemporaryDirectory() as folder_raw:
        folder = Path(folder_raw)
        for row in assets:
            name = row.get("name", "")
            match = re.fullmatch(r"lastdb-([a-z0-9][a-z0-9_-]*)\.manifest\.json", name)
            if not match:
                if name.startswith("lastdb-") and name.endswith(".manifest.json"):
                    raise ListError("Release has a malformed target manifest name")
                continue
            target = match[1]
            if target in manifests or row.get("state") != "uploaded" or not row.get("digest"):
                raise ListError(f"Invalid or duplicate manifest for {target}")
            path = _download_asset(repo, tag, row["name"], folder, MAX_MANIFEST, 180)
            if path.stat().st_size != row.get("size") or row["digest"] != "sha256:" + _sha256_file(path):
                raise ListError(f"GitHub manifest metadata differs for {target}")
            manifest = json.loads(path.read_text(encoding="utf-8"))
            oid = manifest.get("source_git_oid")
            dev_only = manifest.get("dev_only", False)
            if (manifest.get("schema") != "lastdb.mini.bundle.v1" or manifest.get("target") != target
                    or not isinstance(oid, str) or not HEX40.fullmatch(oid) or type(dev_only) is not bool):
                raise ListError(f"Invalid manifest scope for {target}")
            _verify_attestation(path, channel, oid)
            if source is not None and (source != oid or scope != dev_only):
                raise ListError("Release manifests have mixed sources or target scopes")
            source, scope = oid, dev_only
            manifests[target] = manifest
        if not manifests:
            raise ListError(f"Release {tag} has no manifests")
        if scope and channel != "nightly":
            raise ListError("DEV-only scope is valid only for nightly releases")
        if expected_source and source != expected_source:
            raise ListError("Release source differs from the triggering run")
        if expected_dev_only is not None and scope != (expected_dev_only == "true"):
            raise ListError("Release scope differs from the triggering run")
        if channel == "nightly":
            indexes = [row for row in assets if row.get("name") == "nightly.json"]
            if len(indexes) != 1 or indexes[0].get("state") != "uploaded" or not indexes[0].get("digest"):
                raise ListError("Nightly release lacks a unique uploaded index")
            row = indexes[0]
            path = _download_asset(repo, tag, "nightly.json", folder, MAX_MANIFEST, 180)
            if path.stat().st_size != row.get("size") or row["digest"] != "sha256:" + _sha256_file(path):
                raise ListError("GitHub nightly index metadata differs")
            _verify_attestation(path, channel, source)
            index = json.loads(path.read_text(encoding="utf-8"))
            index_scope = index.get("dev_only", False)
            if (index.get("schema") != "lastdb.nightly.release.v1" or index.get("tag") != tag
                    or index.get("source_git_oid") != source or type(index_scope) is not bool or index_scope != scope):
                raise ListError("Nightly index differs from the release scope or triggering run")
    return scope, manifests


def build_entry(channel, repo, release, target, manifests):
    """The list entry for one target, or None when the release has no asset for it."""
    tag = release["tag_name"]
    manifest_name, archive_name = f"lastdb-{target}.manifest.json", f"lastdb-{target}.tar.gz"
    assets = {row["name"]: row for row in release.get("assets", [])}
    if target not in manifests:
        return None
    if archive_name not in assets:
        raise ListError(f"Release {tag} has {manifest_name} but not {archive_name}")
    manifest_row, row = assets[manifest_name], assets[archive_name]
    if manifest_row.get("state") != "uploaded" or row.get("state") != "uploaded":
        raise ListError(f"Release {tag} has unuploaded asset state for {target}")
    with tempfile.TemporaryDirectory() as folder_raw:
        folder = Path(folder_raw)
        manifest = manifests[target]
        artifact = manifest.get("artifact", {})
        archive_sha = str(artifact.get("sha256", ""))
        source_oid = str(manifest.get("source_git_oid", ""))
        if (manifest.get("schema") != "lastdb.mini.bundle.v1" or manifest.get("target") != target
                or artifact.get("file") != archive_name or not HEX64.fullmatch(archive_sha)
                or not HEX40.fullmatch(source_oid)
                or not is_int(artifact.get("size")) or not 0 < artifact["size"] <= MAX_FILE):
            raise ListError(f"The {target} manifest of {tag} differs from lastdb.mini.bundle.v1")
        if manifest.get("signing") == "ad-hoc":
            # The contract has no place for an ad-hoc build, so that target's list does not change.
            print(f"::warning::{tag} {target} is ad-hoc signed; only developer-id releases are listed")
            return None
        if row.get("size") != artifact["size"]:
            raise ListError("The archive size differs from its manifest")
        if not row.get("digest") or row["digest"] != f"sha256:{archive_sha}":
            raise ListError("The archive digest on GitHub is missing or differs from its manifest")
        binaries = {item.get("name"): item for item in manifest.get("binaries", []) if isinstance(item, dict)}
        if set(binaries) != {"lastdb", "lastdbd"} or len(manifest["binaries"]) != 2:
            raise ListError("The manifest must name exactly lastdb and lastdbd")
        archive_path = _download_asset(repo, tag, archive_name, folder, MAX_FILE, 300)
        if archive_path.stat().st_size != artifact["size"] or _sha256_file(archive_path) != archive_sha:
            raise ListError("The downloaded archive differs from its manifest SHA-256 or size")
        _verify_archive_binaries(archive_path, binaries)
        _verify_attestation(archive_path, channel, source_oid)
    _verify_release_provenance(channel, tag, release, manifest, manifests)
    entry = {
        "version": manifest["version"],
        "source_git_oid": source_oid,
        "published_at": fmt(parse_time(release["published_at"], "release published_at")),
        "archive_url": f"https://github.com/{repo}/releases/download/{tag}/{archive_name}",
        "archive_sha256": archive_sha,
        "archive_bytes": artifact["size"],
        "binaries": [{"name": name, "sha256": binaries[name].get("sha256"), "size": binaries[name].get("size")}
                     for name in ("lastdb", "lastdbd")],
        "signing": manifest.get("signing"),
        "rollout": {"percent": ROLLOUT_START[channel], "started_at": fmt(now_utc())},
        "status": "active",
    }
    # A bundle built before the manifest stated its app API has none, and neither has its entry.
    if "app_api_version" in manifest:
        entry["app_api_version"] = manifest["app_api_version"]
    check_entry(entry, channel, target)
    return entry
