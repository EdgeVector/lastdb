#!/usr/bin/env python3
"""Run installable app SDKs against two packaged Apple silicon node releases."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import tomllib

from nightly_package import digest, document, validate_bundle
from nightly_probe import OwnedNode, unpack
from stable_place import place_manifest_schemas
from stable_plan import TARGET, load

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
NODE_ASSET = f"lastdb-{TARGET}"
FLOOR_API = 52
FLOOR_NODE = "0.23.65"
FLOOR_SOURCE = "cb0e315d20fd1238a2bcba8442f7d9a1db195405"
FLOOR_URL = f"https://github.com/EdgeVector/homebrew-lastdb/releases/download/v{FLOOR_NODE}"
FLOOR_SHA = "5f1783c8cf6b1451de578b97d96862f312ba1a43293ad22f81625db3d02090a6"
FLOOR_MANIFEST_SHA = "434f5dfc0eaf655f18734c9de0fdd4478f60c0be43ea03f8c82760edbeda0ab3"
PREVIOUS_SDK = "0.25.0"
PREVIOUS_TS = f"https://github.com/EdgeVector/lastdb/releases/download/sdk-v{PREVIOUS_SDK}"
PREVIOUS_TS_SHA = "24145801f499f4741d8d3e19dea2ac702a7559b2506ab1bdc6432e90a44ef7f9"
PREVIOUS_RUST = "507535325149042811bc95f76f87f83068523745"


def run(argv, cwd, env=None):
    subprocess.run(argv, cwd=cwd, env=env, check=True, timeout=300)


def download(url, path, sha256):
    run(["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "3",
         "--max-time", "120", "--output", str(path), url], path.parent)
    if digest(path) != sha256:
        raise ValueError(f"Digest mismatch for {url}")


def package_sdks(work):
    sdk = REPO / "lastdb_app_sdk"
    version = json.loads((sdk / "package.json").read_text())["version"]
    crate = tomllib.loads((REPO / "lastdb_app_client/Cargo.toml").read_text())
    if version != crate["package"]["version"]:
        raise ValueError("The SDK package versions differ")
    run(["npm", "ci", "--no-audit", "--no-fund"], sdk)
    run(["npm", "run", "build"], sdk)
    run(["npm", "pack", "--ignore-scripts", "--pack-destination", str(work)], sdk)
    cargo_target = work / "cargo-package"
    run(["cargo", "package", "--locked", "--no-verify", "--registry", "crates-io",
         "-p", "lastdb_app_client"], REPO, os.environ | {"CARGO_TARGET_DIR": str(cargo_target)})
    name = f"lastdb_app_client-{version}"
    package = cargo_target / "package" / f"{name}.crate"
    with tarfile.open(package) as archive:
        archive.extractall(work, filter="data")
    return version, work / f"lastdb-app-sdk-{version}.tgz", work / name, digest(package)


def prepare_consumer(directory, tarball, rust_dep):
    directory.mkdir()
    (directory / "package.json").write_text('{"private":true}\n')
    run(["npm", "install", "--ignore-scripts", "--no-audit", "--no-fund", str(tarball)], directory)
    (directory / "probe.mjs").write_bytes((HERE / "stable_sdk_compatibility.mjs").read_bytes())
    (directory / "src").mkdir()
    (directory / "src/main.rs").write_bytes((HERE / "stable_sdk_compatibility.rs").read_bytes())
    (directory / "Cargo.toml").write_text(
        '[package]\nname = "sdk-compatibility-consumer"\nversion = "0.0.0"\n'
        'edition = "2024"\n[dependencies]\nserde_json = "1"\n'
        f"lastdb_app_client = {rust_dep}\n")
    run(["cargo", "build", "--manifest-path", str(directory / "Cargo.toml")], REPO,
        os.environ | {"CARGO_TARGET_DIR": str(directory / "target")})


def prove(directory, bundle, manifest, node_version, source, expected_api=None):
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), directory, node_version)
    app = "sdkcompat"
    schema = f"{app}/Item"
    try:
        unpack(bundle, manifest, node.binaries, node_version, source)
        observed = node.start()
        api_version = observed["api_version"]
        if expected_api is not None and api_version != expected_api:
            raise ValueError(f"Expected socket API {expected_api}, received {api_version}")
        place_manifest_schemas(node, {"app_id": app, "schemas": [{
            "name": "Item", "schema_type": "Hash",
            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
            "fields": {"body": {"type": "String", "description": "Synthetic SDK proof value"}},
        }]})
        grant = node.call("/api/apps/register", {"app": app, "access": {
            "read": [schema], "write": [schema], "extensions": [],
        }})
        if grant.get("app") != app:
            raise ValueError("The daemon registered a different app")
        commands = (["node", "probe.mjs"], [str(directory / "target/debug/sdk-compatibility-consumer")])
        owner_env = node.environment | {"LASTDB_SOCKET_PATH": str(node.socket)}
        app_env = node.environment | {"LASTDB_SOCKET_PATH": str(node.home / "apps.sock"), "LASTDB_APP": app}
        for command in commands:
            run([*command, "--version"], directory, owner_env)
            run(command, directory, app_env)
        return api_version
    finally:
        node.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "bundles", "output"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args()
    plan = load(args.plan)
    validate_bundle(args.bundles, TARGET, plan)
    args.output.mkdir()
    work = args.output.resolve()
    contract = (REPO / "lastdb_node/src/version.rs").read_text()
    if f"pub const MIN_SUPPORTED_API_VERSION: u32 = {FLOOR_API};" not in contract.splitlines():
        raise ValueError("Update the pinned oldest stable node when the socket API floor changes")
    floor_bundle = work / f"{NODE_ASSET}.tar.gz"
    floor_manifest = work / f"{NODE_ASSET}.manifest.json"
    download(f"{FLOOR_URL}/{floor_bundle.name}", floor_bundle, FLOOR_SHA)
    download(f"{FLOOR_URL}/{floor_manifest.name}", floor_manifest, FLOOR_MANIFEST_SHA)
    old_tarball = work / f"lastdb-app-sdk-{PREVIOUS_SDK}.tgz"
    download(f"{PREVIOUS_TS}/{old_tarball.name}", old_tarball, PREVIOUS_TS_SHA)

    version, tarball, crate, crate_sha = package_sdks(work)
    current = work / "current"
    prepare_consumer(current, tarball, "{ path = " + json.dumps(str(crate)) + " }")
    prove(current, floor_bundle, document(floor_manifest), FLOOR_NODE, FLOOR_SOURCE, FLOOR_API)

    previous = work / "previous"
    prepare_consumer(previous, old_tarball, '{ git = "https://github.com/EdgeVector/lastdb.git", '
                     f'rev = "{PREVIOUS_RUST}", version = "={PREVIOUS_SDK}" }}')
    candidate = args.bundles / f"{NODE_ASSET}.tar.gz"
    api = prove(previous, candidate, document(args.bundles / f"{NODE_ASSET}.manifest.json"),
                plan["version"], plan["source"])

    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write(
            "## Packaged SDK compatibility\n\n"
            f"- SDK {version} npm tarball `{digest(tarball)}` and crate `{crate_sha}` passed "
            f"against [stable node {FLOOR_NODE}]({FLOOR_URL}/{floor_bundle.name}) "
            f"(socket API {FLOOR_API}, SHA-256 `{FLOOR_SHA}`).\n"
            f"- SDK {PREVIOUS_SDK} [TypeScript tarball]({PREVIOUS_TS}/{old_tarball.name}) "
            f"(SHA-256 `{PREVIOUS_TS_SHA}`) and "
            f"[Rust Git dependency](https://github.com/EdgeVector/lastdb/tree/{PREVIOUS_RUST}/lastdb_app_client) "
            f"passed against candidate {plan['version']} (socket API {api}, source `{plan['source']}`, "
            f"bundle SHA-256 `{digest(candidate)}`).\n"
            "- Each consumer checked the owner socket version, then created a synthetic record and "
            "read back its exact key, value, and committed revision using a registered app grant "
            "over the app socket.\n")


if __name__ == "__main__":
    main()
