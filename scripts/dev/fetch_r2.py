#!/usr/bin/env python3
"""Fetch a verified native DEV R2 pair into a new private directory."""

import argparse
import base64
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import zipfile

REPO = "EdgeVector/lastdb"
API = f"repos/{REPO}"
WORKFLOW = ".github/workflows/direct-r2-mac.yml"
MAX_ARCHIVE = 1024 ** 3
MAX_BINARY = 512 * 1024 ** 2
PLATFORMS = {
    ("Darwin", "arm64"): ("mac", "aarch64-apple-darwin"),
    ("Linux", "x86_64"): ("linux-x86_64", "x86_64-unknown-linux-gnu"),
    ("Linux", "aarch64"): ("linux-aarch64", "aarch64-unknown-linux-gnu"),
}


class Failure(Exception):
    """A safe, user-facing validation error."""


def require(condition, message):
    if not condition:
        raise Failure(message)


def gh_command(endpoint):
    return ["gh", "api", "--hostname", "github.com", "--method", "GET", endpoint]


def api(endpoint):
    result = subprocess.run(gh_command(endpoint), stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, check=False, timeout=60)
    require(result.returncode == 0, "GitHub metadata request failed")
    return json.loads(result.stdout)


def valid_run(run, workflow_id):
    repo = run.get("repository") or {}
    head = run.get("head_repository") or {}
    return (
        run.get("workflow_id") == workflow_id
        and run.get("path") == WORKFLOW
        and run.get("event") == "workflow_dispatch"
        and run.get("head_branch") == "main"
        and run.get("run_attempt") == 1
        and run.get("status") == "completed"
        and run.get("conclusion") == "success"
        and repo.get("full_name", "").lower() == REPO.lower()
        and head.get("full_name", "").lower() == REPO.lower()
        and repo.get("id") == head.get("id") and repo.get("id") is not None
        and re.fullmatch(r"[0-9a-f]{40}", run.get("head_sha", "")) is not None
    )


def select_run(workflow_id, requested, artifact):
    if requested:
        run = api(f"{API}/actions/runs/{requested}")
        require(run.get("id") == requested and valid_run(run, workflow_id),
                "Requested run is not a successful first-attempt main dispatch")
    else:
        rows = api(f"{API}/actions/workflows/{workflow_id}/runs"
                   "?event=workflow_dispatch&branch=main&status=success&per_page=20")
        run = next((r for r in rows["workflow_runs"] if valid_run(r, workflow_id)), None)
        require(run, "No eligible DEV build found")
    # Never silently downgrade to an older build when a release goes missing.
    name = f"direct-r2-{artifact}-{run['head_sha']}-{run['id']}-1"
    rows = api(f"{API}/actions/runs/{run['id']}/artifacts?per_page=100")
    matches = [item for item in rows["artifacts"] if item.get("name") == name]
    require(len(matches) == 1 and matches[0].get("expired") is False,
            "Expected one unexpired native DEV artifact")
    return run, matches[0]


def verify_workflow(sha):
    source = api(f"{API}/contents/{WORKFLOW}?ref={sha}")
    require(source.get("encoding") == "base64", "Invalid workflow source")
    content = base64.b64decode(source["content"], validate=False).decode("utf-8")
    require("github.ref_protected" in content
            and "github.ref == 'refs/heads/main'" in content
            and f"github.repository == '{REPO}'" in content
            and "dev-r2-1" in content, "Workflow lacks the protected DEV build gate")


def verify_artifact(run, meta):
    scope = meta.get("workflow_run") or {}
    require(type(meta["id"]) is int and meta["id"] > 0
            and scope.get("id") == run["id"]
            and scope.get("head_sha") == run["head_sha"]
            and scope.get("head_branch") == "main"
            and scope.get("repository_id") == run["repository"]["id"]
            and scope.get("head_repository_id") == run["repository"]["id"],
            "Artifact provenance does not match the selected run")
    expires = datetime.datetime.fromisoformat(meta["expires_at"].replace("Z", "+00:00"))
    require(expires > datetime.datetime.now(datetime.timezone.utc), "Artifact has expired")
    size, digest = meta.get("size_in_bytes"), meta.get("digest", "")
    require(type(size) is int and 0 < size <= MAX_ARCHIVE
            and re.fullmatch(r"sha256:[0-9a-f]{64}", digest) is not None,
            "Invalid artifact size or digest")
    return size, digest.removeprefix("sha256:")


def download(item_id, path, expected_size, expected_digest):
    digest, size = hashlib.sha256(), 0
    with subprocess.Popen(gh_command(f"{API}/actions/artifacts/{item_id}/zip"),
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
        try:
            with path.open("xb") as output:
                while chunk := proc.stdout.read(1024 * 1024):
                    size += len(chunk)
                    require(size <= expected_size, "Artifact exceeds its declared size")
                    digest.update(chunk)
                    output.write(chunk)
            require(proc.wait() == 0, "Artifact download failed")
        except BaseException:
            proc.kill()
            proc.wait()
            raise
    require(size == expected_size and digest.hexdigest() == expected_digest,
            "Artifact archive size or digest differs")


def unpack(archive, directory):
    names = {"lastdb", "lastdbd", "manifest.json"}
    with zipfile.ZipFile(archive) as bundle:
        entries = bundle.infolist()
        require(len(entries) == len(names) and {e.filename for e in entries} == names,
                "Artifact filenames differ")
        for entry in entries:
            kind = stat.S_IFMT(entry.external_attr >> 16)
            limit = 16384 if entry.filename == "manifest.json" else MAX_BINARY
            require(entry.orig_filename == entry.filename and kind in (0, stat.S_IFREG)
                    and not entry.flag_bits & 1 and 0 < entry.file_size <= limit,
                    "Invalid artifact member")
            with bundle.open(entry) as src, (directory / entry.filename).open("xb") as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def unique_fields(pairs):
    value = dict(pairs)
    require(len(value) == len(pairs), "Manifest repeats a field")
    return value


def verify_pair(directory, run, target):
    manifest = json.loads((directory / "manifest.json").read_text(), object_pairs_hook=unique_fields)
    keys = {"channel", "source_sha", "run_id", "run_attempt", "binary_sha256",
            "cli_sha256", "target", "build_version"}
    require(set(manifest) == keys and manifest["channel"] == "dev-r2-1"
            and manifest["source_sha"] == run["head_sha"]
            and type(manifest["run_id"]) is int and manifest["run_id"] == run["id"]
            and type(manifest["run_attempt"]) is int and manifest["run_attempt"] == 1
            and manifest["target"] == target
            and manifest["build_version"] == f"bench-{run['head_sha']}-direct-r2-{run['id']}-1",
            "Manifest differs from the selected run or native target")
    for name, field in (("lastdb", "cli_sha256"), ("lastdbd", "binary_sha256")):
        path = directory / name
        require(sha256(path) == manifest[field], "Executable digest differs")
        with path.open("rb") as stream:
            header = stream.read(64)
        if target == "aarch64-apple-darwin":
            require(len(header) >= 16 and header[:4] == b"\xcf\xfa\xed\xfe"
                    and struct.unpack_from("<I", header, 4)[0] == 0x0100000c,
                    "Executable is not native ARM64 Mach-O")
            require(struct.unpack_from("<I", header, 12)[0] == 2, "Mach-O is not executable")
            result = subprocess.run(["/usr/bin/codesign", "--verify", "--strict", str(path)],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            require(result.returncode == 0, "macOS signature verification failed")
        else:
            machine = 62 if target == "x86_64-unknown-linux-gnu" else 183
            require(len(header) >= 64 and header[:6] == b"\x7fELF\x02\x01"
                    and struct.unpack_from("<HH", header, 16) in ((2, machine), (3, machine)),
                    "Executable is not native 64-bit Linux ELF")


def install(directory, destination):
    os.mkdir(destination, 0o700)
    fd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    inode = os.fstat(fd)
    created = []
    try:
        require(inode.st_uid == os.getuid() and stat.S_IMODE(inode.st_mode) == 0o700,
                "Destination is not a private owned directory")
        for name in ("lastdb", "lastdbd", "manifest.json"):
            mode = 0o600 if name == "manifest.json" else 0o700
            out = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                          mode, dir_fd=fd)
            created.append(name)
            with os.fdopen(out, "wb") as dst, (directory / name).open("rb") as src:
                shutil.copyfileobj(src, dst, 1024 * 1024)
    except BaseException:
        for name in created:
            os.unlink(name, dir_fd=fd)
        current = os.stat(destination, follow_symlinks=False)
        if (current.st_dev, current.st_ino) == (inode.st_dev, inode.st_ino):
            os.rmdir(destination)
        raise
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--into", type=Path, required=True, help="Absolute new directory")
    parser.add_argument("--run", type=int, help="Use this workflow run ID")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        require(args.into.is_absolute() and ".." not in args.into.parts
                and args.into.name and not os.path.lexists(args.into),
                "Destination must be an absolute new directory")
        destination = args.into.parent.resolve(strict=True) / args.into.name
        require(args.run is None or args.run > 0, "Invalid run ID")
        native = PLATFORMS.get((platform.system(), platform.machine()))
        require(native is not None, "Unsupported native platform")
        artifact, target = native
        workflow = api(f"{API}/actions/workflows/direct-r2-mac.yml")
        require(workflow.get("path") == WORKFLOW and workflow.get("state") == "active",
                "Unexpected workflow")
        run, item = select_run(workflow["id"], args.run, artifact)
        verify_workflow(run["head_sha"])
        size, digest = verify_artifact(run, item)
        with tempfile.TemporaryDirectory(prefix="lastdb-r2-") as temp:
            directory = Path(temp)
            archive = directory / "artifact.zip"
            download(item["id"], archive, size, digest)
            unpack(archive, directory)
            verify_pair(directory, run, target)
            install(directory, destination)
        print(f"Installed verified DEV pair from run {run['id']} for {target} into {destination}")
    except Failure as error:
        print(f"fetch_r2: {error}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile,
            subprocess.SubprocessError):
        print("fetch_r2: could not verify or install the DEV pair", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
