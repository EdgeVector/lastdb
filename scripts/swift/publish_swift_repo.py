#!/usr/bin/env python3
"""Publish a clean SwiftPM package + semver tag to the Swift distribution repository

Writes Sources, LICENSE, and a consumer README into the distribution repository
via the GitHub Git Data API (no git clone). Package.swift's binaryTarget points
at a public LastDBFFI.xcframework.zip URL on EdgeVector/lastdb so the archive
is not uploaded twice.

Idempotent: an existing annotated tag and published release with the same
Package.swift are verified and left alone.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import pathlib
import re
import subprocess
import textwrap

ROOT = pathlib.Path(__file__).resolve().parents[2]
# Publication destination (declared in .ci-layer.toml publishes_to).
SWIFT_REPO = "EdgeVector/lastdb-swift"
SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
CHECKSUM_RE = re.compile(r"^[0-9a-f]{64}$")

PACKAGE_TEMPLATE = textwrap.dedent(
    """\
    // swift-tools-version: 5.9
    import PackageDescription

    let package = Package(
        name: "LastDB",
        platforms: [.iOS(.v17), .macOS(.v14)],
        products: [.library(name: "LastDB", targets: ["LastDB"])],
        targets: [
            .binaryTarget(name: "LastDBFFI", url: "{url}", checksum: "{checksum}"),
            .target(
                name: "LastDBUniFFI",
                dependencies: ["LastDBFFI"],
                path: "Sources/LastDBUniFFI",
                linkerSettings: [
                    .linkedFramework("SystemConfiguration"),
                    .linkedFramework("Security"),
                    .linkedFramework("CoreServices"),
                    .linkedLibrary("c++"),
                    .linkedLibrary("z"),
                    .linkedLibrary("iconv"),
                    .linkedLibrary("resolv"),
                ]
            ),
            .target(
                name: "LastDB",
                dependencies: ["LastDBUniFFI"],
                path: "Sources/LastDB",
                linkerSettings: [.linkedFramework("Security")]
            ),
        ]
    )
    """
)

README_TEMPLATE = textwrap.dedent(
    """\
    # LastDB Swift SDK

    Embed LastDB in an iOS 17+ or macOS 14+ app through Swift Package Manager.

    ```swift
    dependencies: [
        .package(url: "https://github.com/EdgeVector/lastdb-swift", from: "{version}"),
    ],
    ```

    ```swift
    import LastDB
    let db = try await LastDBNode.open(Configuration())
    defer {{ try? db.close() }}
    ```

    The native library is `LastDBFFI.xcframework.zip` on
    [`EdgeVector/lastdb`](https://github.com/EdgeVector/lastdb/releases)
    (`{asset_tag}`). This repository holds only the Swift package sources and
    the checksummed binaryTarget URL.

    Source: https://github.com/EdgeVector/lastdb/tree/main/swift
    """
)

GITIGNORE = ".DS_Store\n/.build\n/Packages\n/*.xcodeproj\nxcuserdata/\n"

class GitHub:
    def __init__(self, token: str):
        self.env = os.environ.copy()
        self.env["GH_TOKEN"] = token

    def call(self, path: str, method: str = "GET", payload: dict | None = None,
             missing_ok: bool = False, empty_ok: bool = False):
        args = ["gh", "api", "--method", method, f"repos/{SWIFT_REPO}" + (f"/{path}" if path else "")]
        result = subprocess.run(
            args + (["--input", "-"] if payload is not None else []),
            env=self.env,
            input=json.dumps(payload) if payload is not None else None,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if result.returncode:
            if missing_ok and re.search(r"HTTP 404\b", result.stderr):
                return None
            if empty_ok and re.search(r"HTTP 409\b", result.stderr):
                return None
            raise SystemExit(f"{method} {path or SWIFT_REPO} failed: {result.stderr.strip()}")
        return json.loads(result.stdout) if result.stdout.strip() else None

    def ref(self, name: str, empty_ok: bool = False) -> str | None:
        ref = self.call(f"git/ref/{name}", missing_ok=True, empty_ok=empty_ok)
        if ref is None:
            return None
        obj = ref["object"]
        for _ in range(5):
            if obj["type"] == "commit":
                return obj["sha"]
            if obj["type"] != "tag":
                break
            obj = self.call(f"git/tags/{obj['sha']}")["object"]
        raise SystemExit(f"{name} does not point to a commit")


def package_files(url: str, checksum: str, version: str, asset_tag: str) -> dict[str, str]:
    files = {
        "Package.swift": PACKAGE_TEMPLATE.format(url=url, checksum=checksum),
        "README.md": README_TEMPLATE.format(version=version, asset_tag=asset_tag),
        "LICENSE": (ROOT / "LICENSE").read_bytes().decode("utf-8"),
        ".gitignore": GITIGNORE,
    }
    for directory in ("LastDB", "LastDBUniFFI"):
        root = ROOT / "swift" / "Sources" / directory
        for path in sorted(root.rglob("*")):
            if path.is_symlink():
                raise SystemExit(f"symlink in Swift package sources: {path}")
            if path.is_file():
                rel = f"Sources/{directory}/{path.relative_to(root).as_posix()}"
                files[rel] = path.read_bytes().decode("utf-8")
    return files


def blob_sha(content: str) -> str:
    data = content.encode("utf-8")
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def matches(gh: GitHub, commit: str, files: dict[str, str]) -> bool:
    tree = gh.call(f"git/commits/{commit}")["tree"]["sha"]
    listing = gh.call(f"git/trees/{tree}?recursive=1")
    if listing.get("truncated"):
        raise SystemExit("distribution repository tree is truncated")
    actual = {
        entry["path"]: (entry["mode"], entry["sha"])
        for entry in listing["tree"]
        if entry["type"] != "tree"
    }
    expected = {path: ("100644", blob_sha(content)) for path, content in files.items()}
    return actual == expected


def parse_version(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def current_version(gh: GitHub, commit: str) -> str | None:
    message = gh.call(f"git/commits/{commit}")["message"]
    match = re.match(r"LastDB Swift SDK (\d+\.\d+\.\d+)(?:\n|$)", message)
    return match.group(1) if match else None


def main_head(gh: GitHub) -> str:
    head = gh.ref("heads/main", empty_ok=True)
    if head:
        return head
    # The Git Data API cannot write to a completely empty repository.
    initial = gh.call("contents/README.md", "PUT", {
        "message": "Initialize LastDB Swift SDK repository",
        "content": base64.b64encode(b"# LastDB Swift SDK\n").decode("ascii"),
        "branch": "main",
    })
    return initial["commit"]["sha"]


def publish_commit(gh: GitHub, files: dict[str, str], version: str) -> str:
    tagged = gh.ref(f"tags/{version}", empty_ok=True)
    if tagged:
        if not matches(gh, tagged, files):
            raise SystemExit(
                f"tag {version} already exists with different package contents; publish a new version"
            )
        ref = gh.call(f"git/ref/tags/{version}")
        if ref["object"]["type"] != "tag":
            raise SystemExit(f"tag {version} exists but is not an annotated tag")
        print(f"Tag {version} already exists at {tagged}")
        return tagged

    parent = main_head(gh)
    previous = current_version(gh, parent)
    if previous and parse_version(previous) > parse_version(version):
        raise SystemExit(
            f"{SWIFT_REPO} main is at {previous}; refusing to replace it with older {version}"
        )
    if matches(gh, parent, files):
        commit = parent
    else:
        tree = gh.call("git/trees", "POST", {
            "tree": [
                {"path": path, "mode": "100644", "type": "blob", "content": content}
                for path, content in sorted(files.items())
            ]
        })
        commit = gh.call("git/commits", "POST", {
            "message": f"LastDB Swift SDK {version}",
            "tree": tree["sha"],
            "parents": [parent],
        })["sha"]
        gh.call("git/refs/heads/main", "PATCH", {"sha": commit, "force": False})
    annotation = gh.call("git/tags", "POST", {
        "tag": version,
        "message": f"LastDB Swift SDK {version}",
        "object": commit,
        "type": "commit",
    })
    gh.call("git/refs", "POST", {"ref": f"refs/tags/{version}", "sha": annotation["sha"]})
    return commit


def find_release(gh: GitHub, version: str) -> dict | None:
    release = gh.call(f"releases/tags/{version}", missing_ok=True)
    if release is not None:
        return release
    page = 1
    while True:
        rows = gh.call(f"releases?per_page=100&page={page}")
        for row in rows:
            if row["tag_name"] == version:
                return row
        if len(rows) < 100:
            return None
        page += 1


def ensure_release(gh: GitHub, version: str, commit: str, url: str, checksum: str) -> None:
    head = gh.ref("heads/main")
    latest = "true" if head == commit else "false"
    if head and head != commit:
        head_version = current_version(gh, head)
        if head_version and parse_version(head_version) < parse_version(version):
            latest = "true"
    payload = {
        "name": f"LastDB Swift SDK {version}",
        "body": (
            f"LastDB Swift SDK {version}.\n\nBinary: `{url}`\n"
            f"SHA-256: `{checksum}`\nPackage commit: `{commit}`\n"
        ),
        "draft": False,
        "prerelease": False,
        "make_latest": latest,
    }
    existing = find_release(gh, version)
    if existing is None:
        gh.call("releases", "POST", {
            **payload, "tag_name": version, "target_commitish": commit,
        })
        print(f"Created release {version}")
    else:
        gh.call(f"releases/{existing['id']}", "PATCH", payload)
        print(f"Updated release {version}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="Clean semver X.Y.Z")
    parser.add_argument("--asset-url", required=True, help="Public zip URL on EdgeVector/lastdb")
    parser.add_argument("--checksum", required=True, help="SHA-256 of the zip")
    parser.add_argument("--asset-tag", default="", help="Owning EdgeVector/lastdb tag")
    parser.add_argument(
        "--token-env",
        default="SWIFT_SDK_REPO_TOKEN",
        help="Env var for a token that can push to EdgeVector/lastdb-swift",
    )
    parser.add_argument(
        "--output-dir",
        type=pathlib.Path,
        help="Only write the standalone package to this new directory; do not publish",
    )
    args = parser.parse_args()
    if not SEMVER.fullmatch(args.version):
        raise SystemExit(f"version must be X.Y.Z, got {args.version!r}")
    if not CHECKSUM_RE.fullmatch(args.checksum):
        raise SystemExit("checksum must be a 64-char lowercase hex SHA-256")
    if not re.fullmatch(
        r"https://github\.com/EdgeVector/lastdb/releases/download/[^/\s]+/LastDBFFI\.xcframework\.zip",
        args.asset_url,
    ):
        raise SystemExit("asset-url must be a LastDBFFI.xcframework.zip release asset on EdgeVector/lastdb")

    files = package_files(args.asset_url, args.checksum, args.version, args.asset_tag or args.version)
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=False)
        for name, content in files.items():
            path = args.output_dir / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content.encode("utf-8"))
        print(f"Wrote standalone Swift package to {args.output_dir}")
        return 0

    token = os.environ.get(args.token_env) or os.environ.get("GH_PAT") or ""
    if not token:
        raise SystemExit(
            f"missing token: set {args.token_env} or GH_PAT with contents:write on {SWIFT_REPO}"
        )
    gh = GitHub(token)
    if gh.call("", missing_ok=True) is None:
        raise SystemExit(
            f"{SWIFT_REPO} does not exist or the token cannot access it; "
            "create the public repository and grant the token Contents read and write"
        )
    commit = publish_commit(gh, files, args.version)
    ensure_release(gh, args.version, commit, args.asset_url, args.checksum)
    outputs = {"swift_repo_commit": commit, "swift_repo_tag": args.version}
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            for name, value in outputs.items():
                handle.write(f"{name}={value}\n")
    for name, value in outputs.items():
        print(f"{name}={value}")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(
                f"Published `{SWIFT_REPO}` tag `{args.version}` at `{commit}`.\n"
                f"Binary URL: `{args.asset_url}`\n"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
