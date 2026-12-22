"""Check the exact Rust SDK packages from the public sparse index and archive host."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
import tomllib
import urllib.error

from sdk_npm_download import download


MANIFESTS = {
    "lastdb_api": "contracts/lastdb_api/Cargo.toml",
    "lastdb_app_client": "lastdb_app_client/Cargo.toml",
}


def metadata(name, version):
    try:
        rows = download(f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}", 8 * 2**20)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    for line in rows.splitlines():
        row = json.loads(line)
        if row["vers"] != version:
            continue
        if row["name"] != name or row["yanked"] is not False:
            raise ValueError(f"wrong crate or yanked release for {name}@{version}")
        return row
    return None


def verify(name, version, row, package):
    filename = f"{name}-{version}.crate"
    archive = download(f"https://static.crates.io/crates/{name}/{filename}", 16 * 2**20)
    digest = hashlib.sha256(archive).hexdigest()
    if digest != row["cksum"]:
        raise ValueError(f"{filename} differs from the sparse index checksum")
    if package is not None and hashlib.sha256((package / filename).read_bytes()).hexdigest() != digest:
        raise ValueError(f"{filename} differs from the archive just published")
    if name == "lastdb_app_client":
        requirements = [dep["req"] for dep in row["deps"] if dep["name"] == "lastdb_api"
                        and dep["kind"] == "normal" and not dep["optional"] and dep.get("registry") is None]
        api = tomllib.loads(Path(MANIFESTS["lastdb_api"]).read_text())["package"]["version"]
        if requirements != [f"={api}"]:
            raise ValueError(f"{filename} does not require exactly lastdb_api ={api}")
    source = "matched local package" if package is not None else "previously published"
    message = f"Verified {name}@{version} (sha256 {digest}, {source})"
    print(message)
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as stream:
            print(message, file=stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("crate", choices=MANIFESTS)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--probe", action="store_true", help="print present or absent for this exact version")
    mode.add_argument("--package-dir", type=Path, help="compare a new publication to Cargo's package output")
    args = parser.parse_args()
    name = args.crate
    version = tomllib.loads(Path(MANIFESTS[name]).read_text())["package"]["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"invalid {name} release version")
    deadline = time.monotonic() + 180
    while True:
        try:
            row = metadata(name, version)
            if args.probe:
                print("present" if row else "absent")
                return
            if row:
                verify(name, version, row, args.package_dir)
                return
        except urllib.error.HTTPError as error:
            if error.code not in (404, 429, 500, 502, 503, 504):
                raise
        except (urllib.error.URLError, TimeoutError):
            pass
        if time.monotonic() >= deadline:
            raise SystemExit(f"{name}@{version} unavailable from crates.io")
        print(f"Waiting for {name}@{version} on crates.io", file=sys.stderr, flush=True)
        time.sleep(10)


if __name__ == "__main__":
    main()
