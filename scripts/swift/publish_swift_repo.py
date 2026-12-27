#!/usr/bin/env python3
"""Publish a clean SwiftPM package + semver tag to EdgeVector/lastdb-swift

Writes Sources, LICENSE, and a consumer README into the distribution repository
via the GitHub Git Data API (no git clone). Package.swift's binaryTarget points
at a public LastDBFFI.xcframework.zip URL on EdgeVector/lastdb so the archive
is not uploaded twice.

Idempotent: an existing annotated tag and published release with the same
Package.swift are verified and left alone.
"""

from __future__ import annotations

import argparse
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


def run(
    *args: str,
    env: dict[str, str] | None = None,
    check: bool = True,
    input_text: str | None = None,
) -> str:
    result = subprocess.run(
        args, env=env, input=input_text, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if check and result.returncode != 0:
        raise SystemExit(f"command failed: {' '.join(args)}\n{result.stderr.strip()}")
    return result.stdout.strip() if result.returncode == 0 else ""


def api(
    path: str,
    method: str = "GET",
    payload: dict | list | None = None,
    env: dict[str, str] | None = None,
) -> dict | list | None:
    args = ["gh", "api", "--method", method, path]
    if payload is None:
        out = run(*args, env=env, check=False)
        return json.loads(out) if out else None
    out = run(*args, "--input", "-", env=env, input_text=json.dumps(payload))
    return json.loads(out) if out else None


def output(name: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")
    print(f"{name}={value}")


def ensure_repo(token_env: dict[str, str]) -> None:
    existing = api(f"repos/{SWIFT_REPO}", env=token_env)
    if isinstance(existing, dict) and existing.get("full_name"):
        return
    print(f"Creating {SWIFT_REPO}", flush=True)
    api(
        "orgs/EdgeVector/repos",
        method="POST",
        payload={
            "name": "lastdb-swift",
            "description": "LastDB Swift Package Manager distribution",
            "private": False,
            "has_issues": False,
            "has_projects": False,
            "has_wiki": False,
            "auto_init": True,
        },
        env=token_env,
    )


def package_files(url: str, checksum: str, version: str, asset_tag: str) -> dict[str, str]:
    files = {
        "Package.swift": PACKAGE_TEMPLATE.format(url=url, checksum=checksum),
        "README.md": README_TEMPLATE.format(version=version, asset_tag=asset_tag),
        "LICENSE": (ROOT / "LICENSE").read_text(encoding="utf-8"),
        ".gitignore": GITIGNORE,
    }
    for directory in ("LastDB", "LastDBUniFFI"):
        root = ROOT / "swift" / "Sources" / directory
        for path in sorted(root.rglob("*")):
            if path.is_file():
                rel = f"Sources/{directory}/{path.relative_to(root).as_posix()}"
                files[rel] = path.read_text(encoding="utf-8")
    return files


def put_blob(content: str, env: dict[str, str]) -> str:
    blob = api(
        f"repos/{SWIFT_REPO}/git/blobs",
        method="POST",
        payload={"content": content, "encoding": "utf-8"},
        env=env,
    )
    if not isinstance(blob, dict) or not blob.get("sha"):
        raise SystemExit("failed to create git blob")
    return str(blob["sha"])


def main_sha(env: dict[str, str]) -> str | None:
    ref = api(f"repos/{SWIFT_REPO}/git/ref/heads/main", env=env)
    if isinstance(ref, dict):
        obj = ref.get("object") or {}
        if isinstance(obj, dict) and obj.get("sha"):
            return str(obj["sha"])
    return None


def publish_commit(files: dict[str, str], version: str, env: dict[str, str]) -> str:
    parent = main_sha(env)
    tree_entries: list[dict] = [
        {"path": path, "mode": "100644", "type": "blob", "sha": put_blob(content, env)}
        for path, content in sorted(files.items())
    ]
    tree_payload: dict = {"tree": tree_entries}
    if parent:
        parent_commit = api(f"repos/{SWIFT_REPO}/git/commits/{parent}", env=env)
        if not isinstance(parent_commit, dict) or not parent_commit.get("tree"):
            raise SystemExit("failed to read main commit")
        tree_payload["base_tree"] = parent_commit["tree"]["sha"]
        base = api(
            f"repos/{SWIFT_REPO}/git/trees/{parent_commit['tree']['sha']}?recursive=1",
            env=env,
        )
        if isinstance(base, dict):
            keep = set(files)
            for entry in base.get("tree") or []:
                if not isinstance(entry, dict) or entry.get("type") != "blob":
                    continue
                path = entry.get("path")
                if isinstance(path, str) and path not in keep:
                    tree_entries.append(
                        {"path": path, "mode": "100644", "type": "blob", "sha": None}
                    )
    tree = api(
        f"repos/{SWIFT_REPO}/git/trees", method="POST", payload=tree_payload, env=env,
    )
    if not isinstance(tree, dict) or not tree.get("sha"):
        raise SystemExit("failed to create git tree")
    if parent:
        current = api(f"repos/{SWIFT_REPO}/git/commits/{parent}", env=env)
        if isinstance(current, dict) and current.get("tree", {}).get("sha") == tree["sha"]:
            print("Package tree unchanged; keeping HEAD", flush=True)
            return parent
    commit_payload: dict = {"message": f"LastDB Swift SDK {version}", "tree": tree["sha"]}
    if parent:
        commit_payload["parents"] = [parent]
    commit = api(
        f"repos/{SWIFT_REPO}/git/commits", method="POST", payload=commit_payload, env=env,
    )
    if not isinstance(commit, dict) or not commit.get("sha"):
        raise SystemExit("failed to create commit")
    sha = str(commit["sha"])
    if parent:
        api(
            f"repos/{SWIFT_REPO}/git/refs/heads/main",
            method="PATCH",
            payload={"sha": sha, "force": False},
            env=env,
        )
    else:
        api(
            f"repos/{SWIFT_REPO}/git/refs",
            method="POST",
            payload={"ref": "refs/heads/main", "sha": sha},
            env=env,
        )
    return sha


def ensure_tag(version: str, commit: str, env: dict[str, str]) -> None:
    tag = version
    existing = api(f"repos/{SWIFT_REPO}/git/ref/tags/{tag}", env=env)
    if isinstance(existing, dict):
        obj = existing.get("object") or {}
        tagged = str(obj.get("sha") or "")
        if obj.get("type") == "tag":
            annotation = api(f"repos/{SWIFT_REPO}/git/tags/{tagged}", env=env)
            if isinstance(annotation, dict):
                tagged = str((annotation.get("object") or {}).get("sha") or "")
        if tagged and tagged != commit:
            raise SystemExit(
                f"tag {tag} already points at {tagged}, not {commit}; publish a new version"
            )
        print(f"Tag {tag} already exists at {commit}", flush=True)
        return
    annotation = api(
        f"repos/{SWIFT_REPO}/git/tags",
        method="POST",
        payload={
            "tag": tag,
            "message": f"LastDB Swift SDK {version}",
            "object": commit,
            "type": "commit",
        },
        env=env,
    )
    if not isinstance(annotation, dict) or not annotation.get("sha"):
        raise SystemExit("failed to create annotated tag object")
    api(
        f"repos/{SWIFT_REPO}/git/refs",
        method="POST",
        payload={"ref": f"refs/tags/{tag}", "sha": annotation["sha"]},
        env=env,
    )


def ensure_release(
    version: str, commit: str, url: str, checksum: str, env: dict[str, str]
) -> None:
    tag = version
    notes = (
        f"LastDB Swift SDK {version}.\n\nBinary: `{url}`\n"
        f"SHA-256: `{checksum}`\nPackage commit: `{commit}`\n"
    )
    exists = subprocess.run(
        ["gh", "release", "view", tag, "--repo", SWIFT_REPO],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode == 0
    if exists:
        run(
            "gh", "release", "edit", tag, "--repo", SWIFT_REPO,
            "--title", f"LastDB Swift SDK {version}", "--notes", notes, "--latest=true",
            env=env,
        )
        print(f"Updated release {tag}", flush=True)
        return
    run(
        "gh", "release", "create", tag, "--repo", SWIFT_REPO,
        "--title", f"LastDB Swift SDK {version}", "--notes", notes,
        "--target", commit, "--latest=true", "--verify-tag",
        env=env,
    )
    print(f"Created release {tag}", flush=True)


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
    args = parser.parse_args()
    if not SEMVER.fullmatch(args.version):
        raise SystemExit(f"version must be X.Y.Z, got {args.version!r}")
    if not CHECKSUM_RE.fullmatch(args.checksum):
        raise SystemExit("checksum must be a 64-char lowercase hex SHA-256")
    if "LastDBFFI.xcframework.zip" not in args.asset_url:
        raise SystemExit("asset-url must point at LastDBFFI.xcframework.zip")
    token = os.environ.get(args.token_env) or os.environ.get("GH_PAT") or ""
    if not token:
        raise SystemExit(
            f"missing token: set {args.token_env} or GH_PAT with contents:write "
            f"on {SWIFT_REPO}"
        )
    token_env = os.environ.copy()
    token_env["GH_TOKEN"] = token
    asset_tag = args.asset_tag or args.version
    ensure_repo(token_env)
    files = package_files(args.asset_url, args.checksum, args.version, asset_tag)
    commit = publish_commit(files, args.version, token_env)
    ensure_tag(args.version, commit, token_env)
    ensure_release(args.version, commit, args.asset_url, args.checksum, token_env)
    output("swift_repo_commit", commit)
    output("swift_repo_tag", args.version)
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
