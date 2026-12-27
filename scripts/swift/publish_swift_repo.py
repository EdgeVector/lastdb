#!/usr/bin/env python3
"""Publish a clean SwiftPM package commit + semver tag to EdgeVector/lastdb-swift.

Copies Sources, LICENSE, and a consumer README into a lightweight package repo
whose Package.swift binaryTarget points at a public LastDBFFI.xcframework.zip
URL on EdgeVector/lastdb (the archive is not uploaded twice).

Idempotent: an existing annotated tag and published release with the same
Package.swift are verified and left alone.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap

ROOT = pathlib.Path(__file__).resolve().parents[2]
SWIFT_REPO = "EdgeVector/lastdb-swift"
ASSET = "LastDBFFI.xcframework.zip"
SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
CHECKSUM_RE = re.compile(r"^[0-9a-f]{64}$")

PACKAGE_TEMPLATE = textwrap.dedent(
    """\
    // swift-tools-version: 5.9
    import PackageDescription

    let package = Package(
        name: "LastDB",
        platforms: [
            .iOS(.v17),
            .macOS(.v14),
        ],
        products: [
            .library(name: "LastDB", targets: ["LastDB"]),
        ],
        targets: [
            .binaryTarget(
                name: "LastDBFFI",
                url: "{url}",
                checksum: "{checksum}"
            ),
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
                linkerSettings: [
                    .linkedFramework("Security"),
                ]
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
        .package(url: "https://github.com/EdgeVector/lastdb-swift.git", from: "{version}"),
    ],
    ```

    ```swift
    import LastDB

    let db = try await LastDBNode.open(Configuration())
    defer {{ try? db.close() }}
    ```

    The native library is the `LastDBFFI.xcframework.zip` release asset on
    [`EdgeVector/lastdb`](https://github.com/EdgeVector/lastdb/releases)
    (`{asset_tag}`). This repository holds only the Swift package sources and
    the checksummed binaryTarget URL.

    Source and docs: https://github.com/EdgeVector/lastdb/tree/main/swift
    """
)


def run(
    *args: str,
    cwd: pathlib.Path | None = None,
    env: dict[str, str] | None = None,
    check: bool = True,
    input_text: str | None = None,
) -> str:
    result = subprocess.run(
        args,
        cwd=cwd,
        env=env,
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


def api(
    path: str,
    method: str = "GET",
    payload: dict | None = None,
    env: dict[str, str] | None = None,
) -> dict | list | None:
    args = ["gh", "api", "--method", method, path]
    if payload is None:
        out = run(*args, env=env)
        return json.loads(out) if out else None
    args += ["--input", "-"]
    out = run(*args, env=env, input_text=json.dumps(payload))
    return json.loads(out) if out else None


def output(name: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")
    print(f"{name}={value}")


def ensure_repo(token_env: dict[str, str]) -> None:
    code = subprocess.run(
        ["gh", "api", f"repos/{SWIFT_REPO}", "--jq", ".full_name"],
        env=token_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ).returncode
    if code == 0:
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


def write_tree(dest: pathlib.Path, url: str, checksum: str, version: str, asset_tag: str) -> None:
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    shutil.copytree(ROOT / "swift" / "Sources" / "LastDB", dest / "Sources" / "LastDB")
    shutil.copytree(
        ROOT / "swift" / "Sources" / "LastDBUniFFI",
        dest / "Sources" / "LastDBUniFFI",
    )
    shutil.copy2(ROOT / "LICENSE", dest / "LICENSE")
    (dest / "Package.swift").write_text(
        PACKAGE_TEMPLATE.format(url=url, checksum=checksum),
        encoding="utf-8",
    )
    (dest / "README.md").write_text(
        README_TEMPLATE.format(version=version, asset_tag=asset_tag),
        encoding="utf-8",
    )
    (dest / ".gitignore").write_text(
        ".DS_Store\n/.build\n/Packages\n/*.xcodeproj\nxcuserdata/\n",
        encoding="utf-8",
    )


def git_env(token: str, work: pathlib.Path) -> dict[str, str]:
    env = os.environ.copy()
    env["GH_TOKEN"] = token
    env["GIT_TERMINAL_PROMPT"] = "0"
    # Push over HTTPS with the token without embedding it in the remote URL log.
    env["GIT_ASKPASS"] = str(work / "askpass.sh")
    (work / "askpass.sh").write_text(
        "#!/bin/sh\ncase \"$1\" in\n*Username*) echo \"x-access-token\" ;;\n*) echo \"$GH_TOKEN\" ;;\nesac\n",
        encoding="utf-8",
    )
    (work / "askpass.sh").chmod(0o700)
    return env


def publish_git(
    work: pathlib.Path,
    package: pathlib.Path,
    version: str,
    token: str,
) -> str:
    env = git_env(token, work)
    clone = work / "lastdb-swift"
    run(
        "git",
        "clone",
        "--depth",
        "1",
        f"https://github.com/{SWIFT_REPO}.git",
        str(clone),
        env=env,
    )
    run("git", "config", "user.name", "LastDB release", cwd=clone, env=env)
    run("git", "config", "user.email", "release@lastdb.com", cwd=clone, env=env)
    for name in ("Package.swift", "README.md", "LICENSE", ".gitignore", "Sources"):
        path = clone / name
        if path.is_dir():
            shutil.rmtree(path)
        elif path.exists():
            path.unlink()
    for name in ("Package.swift", "README.md", "LICENSE", ".gitignore"):
        shutil.copy2(package / name, clone / name)
    shutil.copytree(package / "Sources", clone / "Sources")
    run("git", "add", "-A", cwd=clone, env=env)
    status = run("git", "status", "--porcelain", cwd=clone, env=env, check=False)
    if status:
        run("git", "commit", "-m", f"LastDB Swift SDK {version}", cwd=clone, env=env)
    else:
        print("Package tree unchanged; keeping HEAD", flush=True)
    run("git", "push", "origin", "HEAD:main", cwd=clone, env=env)
    commit = run("git", "rev-parse", "HEAD", cwd=clone, env=env)
    tag = version
    existing = run(
        "git", "ls-remote", "--tags", "origin", f"refs/tags/{tag}",
        cwd=clone, env=env, check=False,
    )
    if existing:
        tagged = run(
            "git", "rev-parse", f"refs/tags/{tag}^{{commit}}",
            cwd=clone, env=env, check=False,
        )
        if not tagged:
            run("git", "fetch", "origin", f"refs/tags/{tag}:refs/tags/{tag}", cwd=clone, env=env)
            tagged = run("git", "rev-parse", f"refs/tags/{tag}^{{commit}}", cwd=clone, env=env)
        if tagged != commit:
            raise SystemExit(
                f"tag {tag} already points at {tagged}, not {commit}; "
                "publish a new version"
            )
        print(f"Tag {tag} already exists at {commit}", flush=True)
    else:
        run("git", "tag", "-a", tag, "-m", f"LastDB Swift SDK {version}", cwd=clone, env=env)
        run("git", "push", "origin", f"refs/tags/{tag}", cwd=clone, env=env)
    return commit


def ensure_release(version: str, commit: str, url: str, checksum: str, env: dict[str, str]) -> None:
    tag = version
    notes = (
        f"LastDB Swift SDK {version}.\n\n"
        f"Binary: `{url}`\n"
        f"SHA-256: `{checksum}`\n"
        f"Package commit: `{commit}`\n"
    )
    code = subprocess.run(
        ["gh", "release", "view", tag, "--repo", SWIFT_REPO],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ).returncode
    if code == 0:
        run(
            "gh", "release", "edit", tag,
            "--repo", SWIFT_REPO,
            "--title", f"LastDB Swift SDK {version}",
            "--notes", notes,
            "--latest=true",
            env=env,
        )
        print(f"Updated release {tag}", flush=True)
        return
    run(
        "gh", "release", "create", tag,
        "--repo", SWIFT_REPO,
        "--title", f"LastDB Swift SDK {version}",
        "--notes", notes,
        "--target", commit,
        "--latest=true",
        "--verify-tag",
        env=env,
    )
    print(f"Created release {tag}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="Clean semver X.Y.Z")
    parser.add_argument(
        "--asset-url",
        required=True,
        help="Public URL of LastDBFFI.xcframework.zip on EdgeVector/lastdb",
    )
    parser.add_argument("--checksum", required=True, help="SHA-256 of the zip")
    parser.add_argument(
        "--asset-tag",
        default="",
        help="Tag on EdgeVector/lastdb that owns the zip (for README)",
    )
    parser.add_argument(
        "--token-env",
        default="SWIFT_SDK_REPO_TOKEN",
        help="Env var holding a token that can push to EdgeVector/lastdb-swift",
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
            f"on {SWIFT_REPO} (and admin:org repo create if the repo is missing)"
        )
    token_env = os.environ.copy()
    token_env["GH_TOKEN"] = token
    asset_tag = args.asset_tag or args.version

    ensure_repo(token_env)
    with tempfile.TemporaryDirectory(prefix="lastdb-swift-publish-") as temporary:
        work = pathlib.Path(temporary)
        package = work / "package"
        write_tree(package, args.asset_url, args.checksum, args.version, asset_tag)
        commit = publish_git(work, package, args.version, token)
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
