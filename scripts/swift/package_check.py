#!/usr/bin/env python3
"""Validate the LastDB Swift package layout without an Apple toolchain.

Checks Package.swift, VERSION, the thin LastDB sources, and that the
committed UniFFI bindings still expose the symbols the wrapper uses.
Does not build Rust, download an XCFramework, or call a network service.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "Package.swift"
VERSION_FILE = ROOT / "swift" / "VERSION"
BINDINGS = ROOT / "swift" / "Sources" / "LastDBUniFFI" / "lastdb_ffi.swift"
LASTDB_SOURCES = ROOT / "swift" / "Sources" / "LastDB"

REQUIRED_BINDING_SYMBOLS = (
    "openWithSeed",
    "catchUpInProcess",
    "pairingCommit",
    "pairingStart",
    "restoreFromRecoveryPhrase",
    "createDatabase",
    "putRecord",
    "getRecord",
    "listRecords",
    "connectDev",
    "connectCloud",
    "shareLink",
    "grantRenewing",
    "spoolPending",
    "recoveryPhrase",
    "deviceId",
)

REQUIRED_LASTDB_FILES = (
    "Configuration.swift",
    "Errors.swift",
    "Exports.swift",
    "Identity.swift",
    "SeedStore.swift",
    "StoragePaths.swift",
    "LastDBNode.swift",
    "Records.swift",
    "Pairing.swift",
)

REQUIRED_PACKAGE_SNIPPETS = (
    'name: "LastDB"',
    ".iOS(.v17)",
    ".macOS(.v14)",
    'name: "LastDBFFI"',
    'name: "LastDBUniFFI"',
    "LastDBFFI.xcframework",
    '.linkedFramework("SystemConfiguration")',
    '.linkedFramework("Security")',
    '.linkedFramework("CoreServices")',
    '.linkedLibrary("c++")',
    '.linkedLibrary("z")',
    '.linkedLibrary("iconv")',
    '.linkedLibrary("resolv")',
)

REQUIRED_SOURCE_SNIPPETS = (
    ("LastDBNode.swift", "public final class LastDBNode"),
    ("SeedStore.swift", "KeychainAccessibility"),
    ("SeedStore.swift", "afterFirstUnlockThisDeviceOnly"),
    ("Configuration.swift", "allowGenerate"),
    ("Configuration.swift", "keychainAccessibility"),
)


def fail(message: str) -> None:
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(1)


def check_version(text: str) -> str:
    version = text.strip()
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        fail(f"swift/VERSION must be semver X.Y.Z, got {version!r}")
    return version


def check_package(version: str) -> None:
    if not PACKAGE.is_file():
        fail("Package.swift is missing at the repository root")
    body = PACKAGE.read_text(encoding="utf-8")
    for snippet in REQUIRED_PACKAGE_SNIPPETS:
        if snippet not in body:
            fail(f"Package.swift is missing {snippet!r}")
    if f'let version = "{version}"' not in body:
        fail(
            "Package.swift version constant must match swift/VERSION "
            f"({version})"
        )
    if "checksum" not in body:
        fail("Package.swift must declare a release checksum for LastDBFFI")


def check_bindings() -> None:
    if not BINDINGS.is_file():
        fail(f"missing UniFFI bindings at {BINDINGS.relative_to(ROOT)}")
    body = BINDINGS.read_text(encoding="utf-8")
    if "import LastDBFFI" not in body:
        fail("UniFFI bindings must import the LastDBFFI clang module")
    if "import lastdb_ffiFFI" in body:
        fail("UniFFI bindings still import lastdb_ffiFFI; re-run the build script")
    for symbol in REQUIRED_BINDING_SYMBOLS:
        if symbol not in body:
            fail(f"UniFFI bindings missing symbol {symbol}")


def check_lastdb_sources() -> None:
    if not LASTDB_SOURCES.is_dir():
        fail("swift/Sources/LastDB is missing")
    for name in REQUIRED_LASTDB_FILES:
        path = LASTDB_SOURCES / name
        if not path.is_file():
            fail(f"missing {path.relative_to(ROOT)}")
        if path.stat().st_size == 0:
            fail(f"{path.relative_to(ROOT)} is empty")
    for name, snippet in REQUIRED_SOURCE_SNIPPETS:
        text = (LASTDB_SOURCES / name).read_text(encoding="utf-8")
        if snippet not in text:
            fail(f"{name} is missing {snippet!r}")
    # The handle type must not share the module name (shadows LastDB.SeedStore).
    if (LASTDB_SOURCES / "LastDB.swift").is_file():
        fail("LastDB.swift collides with the module name; use LastDBNode.swift")
    for path in LASTDB_SOURCES.glob("*.swift"):
        text = path.read_text(encoding="utf-8")
        if re.search(r"\bpublic\s+(?:final\s+)?class\s+LastDB\b", text):
            fail(f"{path.relative_to(ROOT)} defines class LastDB (module collision)")
    # Thin wrapper must not invent Node methods: every `node.` call site should
    # be a real UniFFI member. Heuristic check against the bindings file.
    bindings = BINDINGS.read_text(encoding="utf-8")
    call_re = re.compile(r"\bnode\.([A-Za-z_][A-Za-z0-9_]*)\s*\(")
    for path in sorted(LASTDB_SOURCES.glob("*.swift")):
        text = path.read_text(encoding="utf-8")
        for match in call_re.finditer(text):
            name = match.group(1)
            if name not in bindings:
                fail(
                    f"{path.relative_to(ROOT)} calls node.{name}(), "
                    "which is not in the UniFFI bindings"
                )


def check_scripts() -> None:
    scripts = ROOT / "scripts" / "swift"
    for name in (
        "package_check.py",
        "verify_package.py",
        "publish_release.py",
        "publish_swift_repo.py",
        "write_package_checksum.py",
    ):
        path = scripts / name
        if not path.is_file():
            fail(f"missing {path.relative_to(ROOT)}")
        compile(path.read_text(encoding="utf-8"), str(path), "exec")
    body = (scripts / "publish_swift_repo.py").read_text(encoding="utf-8")
    if "EdgeVector/lastdb-swift" not in body:
        fail("publish_swift_repo.py must target EdgeVector/lastdb-swift")
    if "binaryTarget" not in body:
        fail("publish_swift_repo.py must emit a binaryTarget Package.swift")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    if not VERSION_FILE.is_file():
        fail("swift/VERSION is missing")
    version = check_version(VERSION_FILE.read_text(encoding="utf-8"))
    check_package(version)
    check_bindings()
    check_lastdb_sources()
    check_scripts()
    print(f"Swift package layout ok (version {version})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
