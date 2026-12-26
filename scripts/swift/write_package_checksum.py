#!/usr/bin/env python3
"""Write the LastDBFFI.xcframework.zip SHA-256 into Package.swift."""

from __future__ import annotations

import argparse
import hashlib
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "Package.swift"
CHECKSUM_RE = re.compile(
    r'(let releaseChecksum = ")[0-9a-fA-F]{64}(")',
)


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "zip_path",
        type=pathlib.Path,
        help="Path to LastDBFFI.xcframework.zip",
    )
    parser.add_argument(
        "--package",
        type=pathlib.Path,
        default=PACKAGE,
        help="Package.swift to rewrite",
    )
    args = parser.parse_args()
    if not args.zip_path.is_file():
        print(f"error: missing zip {args.zip_path}", file=sys.stderr)
        return 1
    checksum = sha256_file(args.zip_path)
    body = args.package.read_text(encoding="utf-8")
    updated, count = CHECKSUM_RE.subn(rf"\g<1>{checksum}\2", body, count=1)
    if count != 1:
        print("error: could not find releaseChecksum in Package.swift", file=sys.stderr)
        return 1
    args.package.write_text(updated, encoding="utf-8")
    print(checksum)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
