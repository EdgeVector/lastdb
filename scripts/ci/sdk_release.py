"""Keep the two generated SDKs and the Rust types publishable on a socket contract change."""

from __future__ import annotations

import json
import re
import subprocess
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
APP = "contracts/snapshots/lastdb-app-api.openapi.json"
OWNER = "contracts/snapshots/lastdb-owner-api.openapi.json"
TYPES = "contracts/lastdb_api/Cargo.toml"
CLIENT = "lastdb_app_client/Cargo.toml"
NPM = "lastdb_app_sdk/package.json"
LOCK = "lastdb_app_sdk/package-lock.json"
MANIFESTS = (NPM, CLIENT, TYPES)


def release_number(version: str) -> tuple[int, ...]:
    if not re.fullmatch(r"(0|[1-9][0-9]*)(\.(0|[1-9][0-9]*)){2}", version):
        raise ValueError(f"expected MAJOR.MINOR.PATCH, got {version!r}")
    return tuple(map(int, version.split(".")))


def package_version(path: str, text: str) -> str:
    package = json.loads(text) if path == NPM else tomllib.loads(text)["package"]
    return package["version"]


def replace_one(text: str, prefix: str, version: str) -> str:
    result, count = re.subn(rf'^({prefix})"[^"]+"', rf'\g<1>"{version}"', text, flags=re.M)
    if count != 1:
        raise ValueError(f"expected one version after {prefix!r}, found {count}")
    return result


def release_files(version: str) -> dict[str, str]:
    """Update only workspace package entries. Unrelated dependencies can share a version."""
    files = {}
    for path in (NPM, LOCK):
        data = json.loads((ROOT / path).read_text())
        data["version"] = version
        if path == LOCK:
            data["packages"][""]["version"] = version
        files[path] = json.dumps(data, indent=2, ensure_ascii=False) + "\n"
    cargo = (ROOT / "Cargo.lock").read_text()
    for path, name in ((TYPES, "lastdb_api"), (CLIENT, "lastdb_app_client")):
        text = replace_one((ROOT / path).read_text(), "version = ", version)
        if path == CLIENT:
            text = replace_one(text, r"lastdb_api = \{[^\n]*?version = ", f"={version}")
        files[path] = text
        cargo = replace_one(cargo, rf'name = "{name}"\nversion = ', version)
    files["Cargo.lock"] = cargo
    return files


def api_versions(text_of) -> tuple[int, int]:
    return tuple(int(json.loads(text_of(path))["info"]["version"]) for path in (APP, OWNER))


def release_target(base: str, current: list[str]) -> str:
    """The SDK release for a contract change. The SDKs have their own semver, apart from
    APP_API_VERSION: a rise of the app or the owner API version is a new major, any other
    contract change a new minor. A newer version already in the manifests (a breaking change of
    the Rust types, such as #[non_exhaustive]) is kept, so a repeated sync keeps its version."""
    def at_base(path: str) -> str:
        return subprocess.check_output(["git", "show", f"{base}:{path}"], cwd=ROOT, text=True)

    previous = max(release_number(package_version(path, at_base(path))) for path in MANIFESTS)
    before = api_versions(at_base)
    after = api_versions(lambda path: (ROOT / path).read_text())
    if any(now < was for now, was in zip(after, before)):
        raise ValueError(f"the API versions cannot move back from {before} to {after}")
    if after != before:
        target = (previous[0] + 1, 0, 0)
    else:
        target = (previous[0], previous[1] + 1, 0)
    latest = max(map(release_number, current))
    return ".".join(map(str, max(target, latest)))


def check_versions(sdk: str, types: str) -> None:
    client = tomllib.loads((ROOT / CLIENT).read_text())
    pin = client["dependencies"]["lastdb_api"]
    if not isinstance(pin, dict) or pin.get("version") != f"={types}":
        raise ValueError(f"{CLIENT} must pin lastdb_api to ={types}")
    lock = json.loads((ROOT / LOCK).read_text())
    if lock["version"] != sdk or lock["packages"][""]["version"] != sdk:
        raise ValueError(f"{LOCK} must name SDK {sdk}")
    packages = tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]
    for name, expected in (("lastdb_app_client", sdk), ("lastdb_api", types)):
        if [p["version"] for p in packages if p["name"] == name and "source" not in p] != [expected]:
            raise ValueError(f"Cargo.lock must name {name} {expected}")


def sync_release(base: str, *, write: bool) -> None:
    changed = subprocess.check_output(
        ["git", "diff", "--name-only", base, "--", APP, OWNER, "contracts/lastdb_api/src/"],
        cwd=ROOT, text=True,
    ).splitlines()
    current = [package_version(path, (ROOT / path).read_text()) for path in MANIFESTS]
    if not changed:
        if not write:
            check_versions(current[0], current[2])
        print("SDK release: app and owner contracts unchanged")
        return

    version = release_target(base, current)
    if write:
        for path, text in release_files(version).items():
            (ROOT / path).write_text(text)
    elif set(current) != {version}:
        raise ValueError(
            f"{changed[0]} changed. Release both SDKs and lastdb_api at {version} "
            f"with the exact Rust pin. Run python3 scripts/ci/sync_contracts.py --sdk-only --base {base}"
        )
    check_versions(version, version)
    print(f"SDK release: {changed[0]} changed, all three packages at {version}")
