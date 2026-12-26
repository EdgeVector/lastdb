"""Verify that a client can download the published SDK before reporting success."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def download(url, limit):
    with urllib.request.urlopen(url, timeout=20) as response:
        if response.status != 200 or response.geturl() != url:
            raise ValueError(f"unexpected download response for {url}")
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"oversized download from {url}")
    return data


def provenance(name, version, integrity, expected_commit):
    """Have npm verify the signature and SLSA bundle before inspecting its workflow."""
    with tempfile.TemporaryDirectory(prefix="sdk-audit-") as folder:
        root = Path(folder)
        (root / "package.json").write_text('{"private":true}\n')
        subprocess.run(
            ["npm", "install", "--registry=https://registry.npmjs.org/", "--ignore-scripts",
             "--no-fund", "--no-audit", "--save-exact", f"{name}@{version}"],
            cwd=root, check=True, timeout=180,
        )
        installed = json.loads((root / "package-lock.json").read_bytes())["packages"]["node_modules/" + name]
        if (installed["version"], installed["integrity"]) != (version, integrity):
            raise ValueError("npm installed different bytes from the verified public download")
        report = json.loads(subprocess.check_output(
            ["npm", "audit", "signatures", "--registry=https://registry.npmjs.org/",
             "--json", "--include-attestations"], cwd=root, timeout=180,
        ))
    for entry in report.get("verified", []):
        if (entry["name"], entry["version"]) != (name, version):
            continue
        for item in entry["attestationBundles"]:
            statement = json.loads(base64.b64decode(item["bundle"]["dsseEnvelope"]["payload"]))
            if statement["predicateType"] != "https://slsa.dev/provenance/v1":
                continue
            build = statement["predicate"]["buildDefinition"]
            workflow = build["externalParameters"]["workflow"]
            repository = "https://github.com/EdgeVector/lastdb"
            if (workflow["repository"] != repository or workflow["path"] != ".github/workflows/sdk-release.yml"
                    or workflow["ref"] not in ("refs/heads/main", f"refs/tags/sdk-v{version}")):
                raise ValueError("unexpected npm provenance workflow")
            source = next(dep for dep in build["resolvedDependencies"]
                          if dep["uri"] == f"git+{repository}@{workflow['ref']}")
            commit = source["digest"]["gitCommit"]
            if expected_commit and commit != expected_commit:
                raise ValueError("wrong source revision in npm provenance")
            return commit
    raise ValueError("no verified npm provenance for the SDK (npm must support --include-attestations)")


def verify(expected, starter):
    root = Path(__file__).resolve().parents[2]
    package = json.loads((root / "lastdb_app_sdk/package.json").read_bytes())
    name = package["name"]
    version = (json.loads((root / "contracts/sdk-baseline.json").read_bytes())["starter_sdk_version"]
               if starter else package["version"])
    if name != "@lastdb/app-sdk" or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("unexpected npm package or version")
    registry = "https://registry.npmjs.org/"
    metadata = json.loads(download(registry + name.replace("/", "%2F") + "/" + version, 2**20))
    if (metadata["name"], metadata["version"]) != (name, version):
        raise ValueError("npm returned the wrong package or version")
    dist = metadata["dist"]
    if not dist["tarball"].startswith(registry + name + "/-/"):
        raise ValueError("unexpected SDK tarball URL")
    archive = download(dist["tarball"], 16 * 2**20)
    integrity = "sha512-" + base64.b64encode(hashlib.sha512(archive).digest()).decode()
    if integrity != dist["integrity"]:
        raise ValueError("the downloaded SDK does not match npm integrity")
    digest = hashlib.sha256(archive).hexdigest()
    if expected and digest != expected:
        raise ValueError("npm did not serve the exact SDK archive just published")
    commit = provenance(name, version, integrity, os.getenv("GITHUB_SHA") if expected else None)
    message = f"Verified {name}@{version} (sha256 {digest}, npm provenance sdk-release.yml at {commit})"
    print(message)
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as stream:
            print(message, file=stream)
    if output := os.getenv("GITHUB_OUTPUT"):
        with open(output, "a") as stream:
            print(f"public_sha256={digest}", file=stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--sha256", help="digest of a newly published archive")
    mode.add_argument("--starter", action="store_true", help="verify the published starter pin")
    args = parser.parse_args()
    deadline = time.monotonic() + (120 if args.starter else 900)
    while True:
        try:
            verify(args.sha256, args.starter)
            return
        except urllib.error.HTTPError as error:
            if error.code not in (404, 429, 500, 502, 503, 504) or time.monotonic() >= deadline:
                raise
            print(f"Waiting for npm distribution (HTTP {error.code})", flush=True)
        except (urllib.error.URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
        time.sleep(30)


if __name__ == "__main__":
    main()
