#!/usr/bin/env python3
"""Check that lastdb_app_sdk can be published, and write a job summary.

Reads lastdb_app_sdk/package.json, package-lock.json and the output of
`npm pack --dry-run --json`. Fails when the manifest is not publishable, when
a version differs (package.json, package-lock.json, the release tag), or when
the tarball holds a file outside the allowed list.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

SDK = Path(__file__).resolve().parents[2] / "lastdb_app_sdk"
SEMVER = re.compile(r"^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$")
ALLOWED_TOP = {"package.json", "README.md", "LICENSE"}
ALLOWED_PREFIX = "dist/"
FORBIDDEN = re.compile(r"(\.map$|\.env|\.npmrc|secret|fixture|\.tgz$|node_modules/|/__tests__/|\.test\.)", re.I)


def _load_pack_entry(raw_pack: object, expected_name: object) -> dict[str, object]:
    """Normalize npm <=11 (`[{...}]`) and npm >=12 (`{"<name>": {...}}`) pack JSON."""
    if not isinstance(expected_name, str) or not expected_name:
        raise ValueError("package.json has no valid package name to match pack output")
    if isinstance(raw_pack, list):
        if len(raw_pack) != 1 or not isinstance(raw_pack[0], dict):
            raise ValueError(f"npm pack JSON array must contain 1 object, got {len(raw_pack)}")
        entry = raw_pack[0]
    elif isinstance(raw_pack, dict):
        if len(raw_pack) != 1:
            raise ValueError(f"npm pack JSON object must contain 1 entry, got {len(raw_pack)}")
        key, entry = next(iter(raw_pack.items()))
        if key != expected_name or not isinstance(entry, dict):
            raise ValueError(f"npm pack JSON key {key!r} does not match manifest name {expected_name!r}")
    else:
        raise ValueError(f"unexpected npm pack JSON shape: {type(raw_pack).__name__}")
    pack_name = entry.get("name")
    if pack_name is not None and pack_name != expected_name:
        raise ValueError(f"npm pack entry name {pack_name!r} does not match manifest name {expected_name!r}")
    files = entry.get("files")
    if not isinstance(files, list) or any(not isinstance(item, dict) or not isinstance(item.get("path"), str) for item in files):
        raise ValueError("npm pack entry has an invalid files list")
    return entry


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pack", type=Path, required=True, help="npm pack --dry-run --json output")
    parser.add_argument("--tag", default="", help="release tag, sdk-v<version>; empty for a branch run")
    parser.add_argument("--summary", type=Path, default=None, help="file to append the summary to")
    args = parser.parse_args()

    errors: list[str] = []
    manifest = json.loads((SDK / "package.json").read_text())
    lock = json.loads((SDK / "package-lock.json").read_text())
    version = manifest.get("version", "")

    if manifest.get("name") != "@lastdb/app-sdk":
        errors.append(f"package name is {manifest.get('name')!r}, expected '@lastdb/app-sdk'")
    if manifest.get("private"):
        errors.append("package.json has private: true")
    if manifest.get("license") != "Apache-2.0":
        errors.append(f"license is {manifest.get('license')!r}, expected 'Apache-2.0'")
    if not SEMVER.match(version):
        errors.append(f"version {version!r} is not semver")
    if manifest.get("publishConfig", {}).get("access") != "public":
        errors.append("publishConfig.access is not 'public'")
    if "github.com/EdgeVector/lastdb" not in manifest.get("repository", {}).get("url", ""):
        errors.append("repository.url does not name EdgeVector/lastdb (npm provenance needs it)")
    if lock.get("version") != version or lock.get("packages", {}).get("", {}).get("version") != version:
        errors.append(f"package-lock.json version differs from package.json {version}")
    if args.tag and args.tag != f"sdk-v{version}":
        errors.append(f"tag {args.tag} differs from package version sdk-v{version}")

    try:
        raw_pack = json.loads(args.pack.read_text())
        pack = _load_pack_entry(raw_pack, manifest.get("name"))
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        msg = f"invalid npm pack JSON: {exc}"
        print(f"::error::{msg}")
        return 1

    paths = [f["path"] for f in pack["files"]]
    for path in paths:
        if path not in ALLOWED_TOP and not path.startswith(ALLOWED_PREFIX):
            errors.append(f"unexpected file in the tarball: {path}")
        elif FORBIDDEN.search(path):
            errors.append(f"forbidden file in the tarball: {path}")
    for entry in ("dist/index.js", "dist/index.d.ts", "README.md", "LICENSE"):
        if entry not in paths:
            errors.append(f"tarball lacks {entry}")

    lines = [
        "## @lastdb/app-sdk package check",
        "",
        f"- version: `{version}`" + (f", tag `{args.tag}`" if args.tag else ", branch run (no tag)"),
        f"- tarball: `{pack['filename']}`, {pack['entryCount']} files, {pack['size']} bytes packed, {pack['unpackedSize']} bytes unpacked",
        f"- result: {'FAILED' if errors else 'ok'}",
        "",
    ]
    lines += [f"- ERROR: {e}" for e in errors]
    lines += ["", "<details><summary>Files in the tarball</summary>", "", "```"] + paths + ["```", "</details>", ""]
    text = "\n".join(lines)
    print(text)
    target = args.summary or (Path(os.environ["GITHUB_STEP_SUMMARY"]) if os.environ.get("GITHUB_STEP_SUMMARY") else None)
    if target:
        with target.open("a") as handle:
            handle.write(text + "\n")
    for e in errors:
        print(f"::error::{e}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
