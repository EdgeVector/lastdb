#!/usr/bin/env python3
"""Every JSON example in docs/app-api.md is a value of the contract type it names.

Each fenced ```json block must follow a marker comment that names a component schema of
the contract (the generated OpenAPI documents in `contracts/snapshots/`, as compiled into
`scripts/lib/lastdb_contract.py`):

    <!-- contract: WriteRequest -->
    ```json
    {"mutations": [...]}
    ```

Only blank lines may sit between the marker and the fence. The block must be one JSON
value, and it must match that schema exactly (closed objects, required fields, enums,
bounds). A ```json block with no marker, a marker with no block, and a marker that names
no schema all fail. The checker is `scripts/lib/lastdb_contract.py`, the same one that checks
every exchange of the operation scripts on live calls.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "lib"))
import lastdb_contract  # noqa: E402

DOCS = ("docs/app-api.md",)
REPLY_EXAMPLES = frozenset({"DatabasesGrantReply", "DatabasesStatusReply", "WritePending"})
MARKER = re.compile(r"^\s*<!--\s*contract:\s*([A-Za-z0-9_]+)\s*-->\s*$")
FENCE = re.compile(r"^\s*```(\S*)\s*$")


def blocks(lines: list[str]):
    """Yield (line number, info string, body, marker name or None) for each fenced block."""
    marker, marker_line = None, 0
    i = 0
    while i < len(lines):
        line = lines[i]
        found = MARKER.match(line)
        if found:
            if marker is not None:
                yield marker_line, None, None, marker
            marker, marker_line = found.group(1), i + 1
            i += 1
            continue
        fence = FENCE.match(line)
        if fence:
            start, info = i + 1, fence.group(1)
            j = i + 1
            while j < len(lines) and not re.match(r"^\s*```\s*$", lines[j]):
                j += 1
            yield start, info, "\n".join(lines[i + 1:j]), marker
            marker = None
            i = j + 1
            continue
        if line.strip() and marker is not None:
            yield marker_line, None, None, marker
            marker = None
        i += 1
    if marker is not None:
        yield marker_line, None, None, marker


def check(path: Path) -> list[str]:
    errors = []
    rel = path.relative_to(ROOT)
    lines = path.read_text(encoding="utf-8").splitlines()
    checked = 0
    seen = set()
    for line, info, body, marker in blocks(lines):
        if info is None:
            errors.append(f"{rel}:{line}: marker `contract: {marker}` is not followed by a ```json block")
            continue
        if info != "json":
            if marker is not None:
                errors.append(f"{rel}:{line}: marker `contract: {marker}` is on a ```{info} block, not ```json")
            continue
        if marker is None:
            errors.append(f"{rel}:{line}: ```json block has no `<!-- contract: Type -->` marker")
            continue
        schema = lastdb_contract.SCHEMAS.get(marker)
        if schema is None:
            errors.append(f"{rel}:{line}: `{marker}` is not a schema of the generated contract")
            continue
        try:
            value = json.loads(body)
        except json.JSONDecodeError as error:
            errors.append(f"{rel}:{line}: the `{marker}` example is not JSON: {error}")
            continue
        # Replies allow future fields on the wire. Examples should name fields
        # that exist in this version of the contract so readers can use them.
        if schema.get("properties") and isinstance(value, dict):
            unknown = value.keys() - schema.get("properties", {}).keys()
            if unknown:
                errors.append(f"{rel}:{line}: unknown {marker} fields: {sorted(unknown)}")
                continue
        found = lastdb_contract.mismatch(schema, value, "$")
        if found:
            errors.append(f"{rel}:{line}: the example is not a `{marker}`: {found}")
            continue
        checked += 1
        seen.add(marker)
    if str(rel) == "docs/app-api.md":
        missing = REPLY_EXAMPLES - seen
        if missing:
            errors.append(f"{rel}: missing contract examples for {sorted(missing)}")
    if not errors and checked == 0:
        errors.append(f"{rel}: no marked JSON examples")
    if not errors:
        print(f"docs-contract: {rel}: {checked} examples match their contract types")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path)
    args = parser.parse_args()
    paths = [p.resolve() for p in args.paths] or [ROOT / doc for doc in DOCS]
    errors = [error for path in paths for error in check(path)]
    for error in errors:
        print(f"docs-contract: FAIL {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
