#!/usr/bin/env python3
"""The disk format manifest names every stored type and every constant of `contracts/disk_format`.

The manifest (`contracts/snapshots/disk-format.manifest.json`) is the Home contract's snapshot,
and `HOME_FORMAT` (the home marker's writer format) moves when it changes. That rule covers a stored shape only when the shape is
in the manifest. The crate builds the manifest from its own items; this check reads the source
and refuses an item the manifest does not hold:

1. Every serde type of a `dto_*.rs` file (a `pub struct` with members or a `pub enum` that
   derives `Serialize` or `Deserialize`) is a key of the manifest's `schemas`. A type is there
   when a file or row of `stored.rs` reaches it, so a type that no stored file or row names
   fails here. A tuple struct around one scalar has the shape of that scalar and no schema of
   its own, and a type without a serde derive is not stored.
2. Every `pub const` of `binary.rs`, `crypto.rs`, `kv.rs`, `layout.rs` and `versions.rs` is a
   member of that module's manifest section. A constant is there when it is declared inside the
   module's `manifest_consts!` block.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "contracts/disk_format/src"
SNAPSHOT = ROOT / "contracts/snapshots/disk-format.manifest.json"
SECTIONS = {
    "binary.rs": "binary_formats", "crypto.rs": "crypto_domains", "kv.rs": "kv",
    "layout.rs": "layout", "versions.rs": "versions",
}
TYPE = re.compile(r"((?:^(?:#\[|///|//).*\n|^    .*\n|^\)\]\n)*)^pub (?:struct|enum) ([A-Za-z0-9_]+)(?!\w|\()",
                  re.MULTILINE)
SERDE = re.compile(r"\b(?:Serialize|Deserialize)\b")
CONST = re.compile(r"^\s*pub const ([A-Z0-9_]+)\s*:", re.MULTILINE)


def missing(manifest: dict) -> list[str]:
    found = []
    schemas = manifest.get("schemas", {})
    for path in sorted(SOURCE.glob("dto_*.rs")):
        for attributes, name in TYPE.findall(path.read_text(encoding="utf-8")):
            if SERDE.search(attributes) and name not in schemas:
                found.append(f"{path.name}: type {name} is in no stored file or row of stored.rs")
    for filename, section in SECTIONS.items():
        held = manifest.get(section, {})
        for name in CONST.findall((SOURCE / filename).read_text(encoding="utf-8")):
            if name not in held:
                found.append(f"{filename}: constant {name} is outside the manifest_consts! block")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=Path, default=SNAPSHOT, help="the manifest to check")
    args = parser.parse_args()
    found = missing(json.loads(args.manifest.read_text(encoding="utf-8")))
    for line in found:
        print(f"::error::disk format manifest: {line}")
    if not found:
        print("disk format manifest: every stored type and constant of disk_format is in it")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
