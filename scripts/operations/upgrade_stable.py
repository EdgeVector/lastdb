"""The stable release that a Homebrew user runs now, as the previous build of the upgrade proof."""
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile

from record_runs import require

TAP = "EdgeVector/homebrew-lastdb"
TARGET = "aarch64-apple-darwin"
ASSET = f"lastdb-{TARGET}.tar.gz"
MANIFEST = f"lastdb-{TARGET}.manifest.json"


def gh(*arguments):
    result = subprocess.run(["gh", *arguments], capture_output=True, text=True, check=False, timeout=600)
    require(result.returncode == 0, f"gh {' '.join(arguments[:3])} failed: {result.stderr[-800:]}")
    return result.stdout


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def latest_stable_tag():
    """The newest published stable of the tap: not a draft, not a pre-release (a failed promotion stays one)."""
    releases = json.loads(gh("release", "list", "-R", TAP, "--limit", "30", "--json", "tagName,isDraft,isPrerelease"))
    for release in releases:
        if not release["isDraft"] and not release["isPrerelease"] and release["tagName"].startswith("v"):
            return release["tagName"]
    raise RuntimeError(f"no stable release of {TAP} among the newest 30")


def fetch_stable(work, tag=None):
    """The binaries of one stable release (the newest when `tag` is None), checked against its sums and its manifest."""
    tag = tag or latest_stable_tag()
    folder = work / tag
    folder.mkdir(mode=0o700, parents=True)
    for name in (MANIFEST, "SHA256SUMS.txt", ASSET):
        gh("release", "download", tag, "-R", TAP, "-p", name, "-D", str(folder))
    sums = {}
    for line in (folder / "SHA256SUMS.txt").read_text().splitlines():
        parts = line.split()
        if len(parts) == 2:
            sums[parts[1].lstrip("*")] = parts[0]
    for name in (MANIFEST, ASSET):
        require(sums.get(name) == sha256(folder / name), f"{name} of {tag} does not match SHA256SUMS.txt")
    manifest = json.loads((folder / MANIFEST).read_text())
    require(manifest["target"] == TARGET and tag == f"v{manifest['version']}", f"{tag} has an unexpected manifest")
    binaries = folder / "bin"
    binaries.mkdir(mode=0o700)
    wanted = {entry["name"]: entry["sha256"] for entry in manifest["binaries"]}
    with tarfile.open(folder / ASSET, "r:gz") as archive:
        for member in archive.getmembers():
            name = Path(member.name).name
            if member.isfile() and name in ("lastdb", "lastdbd"):
                (binaries / name).write_bytes(archive.extractfile(member).read())
                (binaries / name).chmod(0o755)
    for name in ("lastdb", "lastdbd"):
        require((binaries / name).is_file(), f"{ASSET} of {tag} holds no {name}")
        require(sha256(binaries / name) == wanted[name], f"{name} of {tag} does not match its manifest")
    return {"tag": tag, "source_git_oid": manifest["source_git_oid"], "version": manifest["version"],
            "daemon": binaries / "lastdbd", "cli": binaries / "lastdb", "skipped": []}
