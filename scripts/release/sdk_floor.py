"""Exercise packaged SDKs against the oldest supported signed LastDB bundle."""

import argparse
import json
import os
from pathlib import Path

from nightly_package import digest, document
from nightly_probe import download_sdk_input, package_sdks, prepare_consumer, prove_sdk_consumer

NODE_ASSET = "lastdb-aarch64-apple-darwin"
# v0.23.65 starts the stable API 52 series. v0.23.64 reports API 51.
FLOOR_API = 52
FLOOR_NODE = "0.23.65"
FLOOR_SOURCE = "cb0e315d20fd1238a2bcba8442f7d9a1db195405"
FLOOR_URL = f"https://github.com/EdgeVector/homebrew-lastdb/releases/download/v{FLOOR_NODE}"
FLOOR_SHA = "5f1783c8cf6b1451de578b97d96862f312ba1a43293ad22f81625db3d02090a6"
FLOOR_MANIFEST_SHA = "434f5dfc0eaf655f18734c9de0fdd4478f60c0be43ea03f8c82760edbeda0ab3"


def prove(work):
    contract = (Path(__file__).resolve().parents[2] / "contracts/lastdb_api/src/version.rs").read_text()
    if f"pub const MIN_SUPPORTED_API_VERSION: u32 = {FLOOR_API};" not in contract.splitlines():
        raise ValueError("Update the pinned oldest stable node when the socket API floor changes")
    floor_bundle = work / f"{NODE_ASSET}.tar.gz"
    floor_manifest = work / f"{NODE_ASSET}.manifest.json"
    download_sdk_input(f"{FLOOR_URL}/{floor_bundle.name}", floor_bundle, FLOOR_SHA)
    download_sdk_input(f"{FLOOR_URL}/{floor_manifest.name}", floor_manifest, FLOOR_MANIFEST_SHA)
    version, tarball, crate, crate_sha = package_sdks(work)
    current = work / "current"
    prepare_consumer(current, tarball, "{ path = " + json.dumps(str(crate)) + " }")
    prove_sdk_consumer(current, floor_bundle, document(floor_manifest), FLOOR_NODE, FLOOR_SOURCE, FLOOR_API)
    with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a") as summary:
        summary.write(
            "## Packaged SDKs on the supported floor\n\n"
            f"- SDK {version} npm tarball `{digest(tarball)}` and crate `{crate_sha}` passed "
            f"against [stable node {FLOOR_NODE}]({FLOOR_URL}/{floor_bundle.name}) "
            f"(socket API {FLOOR_API}, SHA-256 `{FLOOR_SHA}`).\n"
            "- Both consumers created and read back an exact record under an app grant.\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir()
    prove(args.output.resolve())
