"""Verify that a client can download the published SDK before reporting success."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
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


def verify(expected):
    package = json.loads((Path(__file__).resolve().parents[2] / "lastdb_app_sdk/package.json").read_bytes())
    name, version = package["name"], package["version"]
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
    print(f"Verified public download of {name}@{version} (sha256 {digest})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sha256", help="digest of a newly published archive")
    args = parser.parse_args()
    deadline = time.monotonic() + 900
    while True:
        try:
            verify(args.sha256)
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
