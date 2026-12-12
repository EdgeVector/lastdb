#!/usr/bin/env python3
"""Install `@lastdb/app-sdk` into an app checkout from this repository when npm does not serve its pin.

A scaffold or an example pins `@lastdb/app-sdk` exactly. The pull request that raises the SDK, and
main until the SDK release publishes it, pin a version npm does not serve yet. Then the app must
install the SDK of this checkout, packed at the same version, so the proof covers the code it ships.

`use_local_sdk(app_dir)` does nothing when npm serves the pin. Otherwise it packs this checkout's
SDK once (into `$LASTDB_LOCAL_SDK_DIR`, else a fixed folder under `$RUNNER_TEMP` or the temporary
directory), rewrites the dependency in `package.json` to `file:<tarball>` and deletes the lockfile,
so the next `bun install` reads the tarball and never asks npm. `bun add file:<tarball>` is not
enough: bun still resolves the old exact pin from npm.

From a shell: `python3 scripts/lib/local_sdk.py <app_dir>`, then `bun install` in that folder.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

SDK_NAME = "@lastdb/app-sdk"
SDK_DIR = Path(__file__).resolve().parents[2] / "lastdb_app_sdk"
LOCKFILES = ("bun.lock", "bun.lockb", "package-lock.json")


def published(version):
    """Whether npm serves `SDK_NAME@version`. An npm that does not answer counts as no: the local
    SDK is the same source, so the proof still runs."""
    try:
        done = subprocess.run(["npm", "view", f"{SDK_NAME}@{version}", "version"], text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=60, check=False)
    except subprocess.TimeoutExpired:
        print(f"npm did not answer for {SDK_NAME}@{version} within 60 s; using the local SDK", flush=True)
        return False
    return done.returncode == 0 and done.stdout.strip() == version


def pack_dir():
    named = os.environ.get("LASTDB_LOCAL_SDK_DIR")
    if named:
        return Path(named)
    return Path(os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()) / "lastdb-local-sdk"


def _run(argv, cwd):
    done = subprocess.run(argv, cwd=cwd, text=True, capture_output=True, timeout=900, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(argv)} exited {done.returncode}: {(done.stderr or done.stdout)[-1500:]}")
    return done.stdout


def local_tarball(version):
    """The SDK of this checkout packed once; its version must be `version`."""
    local = json.loads((SDK_DIR / "package.json").read_text())["version"]
    if local != version:
        raise RuntimeError(f"the app pins {SDK_NAME} {version}, npm does not serve it, and this checkout's SDK is {local}")
    folder = pack_dir()
    tarball = folder / f"lastdb-app-sdk-{version}.tgz"
    if tarball.is_file():
        return tarball
    folder.mkdir(parents=True, exist_ok=True)
    if not (SDK_DIR / "node_modules").is_dir():
        _run(["npm", "ci", "--no-audit", "--no-fund"], SDK_DIR)
    # `npm pack` runs the SDK's prepack: a clean build from the contract.
    name = _run(["npm", "pack", "--pack-destination", str(folder)], SDK_DIR).strip().splitlines()[-1]
    if folder / name != tarball:
        raise RuntimeError(f"npm pack wrote {name}, expected {tarball.name}")
    return tarball


def use_local_sdk(app_dir):
    """Point `app_dir` at the packed SDK of this checkout when npm does not serve its pin. Returns the tarball or None."""
    app_dir = Path(app_dir).resolve()
    manifest = app_dir / "package.json"
    package = json.loads(manifest.read_text())
    pin = package.get("dependencies", {}).get(SDK_NAME)
    if pin is None or pin.startswith("file:") or published(pin):
        return None
    tarball = local_tarball(pin)
    package["dependencies"][SDK_NAME] = f"file:{tarball}"
    manifest.write_text(json.dumps(package, indent=2) + "\n")
    for lockfile in LOCKFILES:
        (app_dir / lockfile).unlink(missing_ok=True)
    print(f"{SDK_NAME} {pin} is not on npm yet: {app_dir.name} installs the SDK of this checkout ({tarball})",
          file=sys.stderr, flush=True)
    return tarball


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: local_sdk.py <app_dir>")
    use_local_sdk(sys.argv[1])
