#!/usr/bin/env python3
"""Install `@lastdb/app-sdk` into an app checkout from this repository when npm does not serve its pin.

A scaffold or an example pins `@lastdb/app-sdk` exactly. The pull request that raises the SDK, and
main until the SDK release publishes it, pin a version npm does not serve yet. Then the app must
install the SDK of this checkout, packed at the same version, so the proof covers the code it ships.

A published pin can still be unlocked: the committed lockfile names an older SDK until the pull
request that follows the release locks the new one, and `bun install --frozen-lockfile` refuses
that checkout. Then the lockfile is deleted, so the next `bun install` locks the published pin.

When the pin differs from this checkout and no lockfile needs repair, Bun installs the
exact pin directly. Only a matching SDK can serve as a local fallback. In that case, if
npm does not serve the pin, pack this checkout once under `$LASTDB_LOCAL_SDK_DIR` or the
temporary directory, rewrite the dependency to `file:<tarball>` and remove the old lockfile.

From a shell: `python3 scripts/lib/local_sdk.py <app_dir>`, then `bun install` in that folder.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

SDK_NAME = "@lastdb/app-sdk"
SDK_DIR = Path(__file__).resolve().parents[2] / "lastdb_app_sdk"
LOCKFILES = ("bun.lock", "bun.lockb", "package-lock.json")


def published(version):
    """If npm does not answer, only an exact local version can supply the package."""
    try:
        done = subprocess.run(["npm", "view", f"{SDK_NAME}@{version}", "version"], text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=60, check=False)
    except subprocess.TimeoutExpired:
        print(f"npm did not answer for {SDK_NAME}@{version} within 60 s", file=sys.stderr, flush=True)
        return False
    return done.returncode == 0 and done.stdout.strip() == version


def locked(app_dir, version):
    """Whether the committed lockfile locks `SDK_NAME@version`. No lockfile has nothing stale."""
    lockfile = app_dir / "bun.lock"
    if not lockfile.is_file():
        return not any((app_dir / name).is_file() for name in LOCKFILES)
    return f'"{SDK_NAME}@{version}"' in lockfile.read_text()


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


def checkout_version():
    return json.loads((SDK_DIR / "package.json").read_text())["version"]


def local_tarball(version):
    """The SDK of this checkout packed once; its version must be `version`."""
    local = checkout_version()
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
    """Point `app_dir` at the packed SDK of this checkout when npm does not serve its pin, or drop
    a lockfile that does not lock a published pin. Returns what changed (the tarball, or the
    deleted lockfile), or None; after a change the caller runs `bun install` before a frozen one."""
    app_dir = Path(app_dir).resolve()
    manifest = app_dir / "package.json"
    package = json.loads(manifest.read_text())
    pin = package.get("dependencies", {}).get(SDK_NAME)
    if pin is None or pin.startswith("file:"):
        return None
    # Every caller installs with Bun. If this checkout cannot supply the exact pin and
    # there is no stale lock to repair, an npm metadata request can only delay that install.
    if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", pin) and pin != checkout_version() and locked(app_dir, pin):
        print(f"Bun will install {SDK_NAME} {pin} directly", file=sys.stderr, flush=True)
        return None
    if published(pin):
        if locked(app_dir, pin):
            return None
        stale = app_dir / "bun.lock"
        for lockfile in LOCKFILES:
            (app_dir / lockfile).unlink(missing_ok=True)
        print(f"{SDK_NAME} {pin} is on npm but {app_dir.name}'s lockfile locks another version: "
              "the next bun install locks it again", file=sys.stderr, flush=True)
        return stale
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
