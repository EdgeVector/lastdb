#!/usr/bin/env python3
"""Check the frozen home declaration and regenerate its documentation with --write."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

CATALOG = Path("contracts/catalog.json")
DOC = Path("docs/home-format.md")
START = "<!-- begin generated storage.home -->"
END = "<!-- end generated storage.home -->"


def check_base(base, entry):
    if not base or set(base) == {"0"}:
        return "checked without a base revision"
    # Missing revision or a failed git read must fail the check.
    files = subprocess.check_output(["git", "ls-tree", "--name-only", base, "--", str(CATALOG)])
    if not files:
        return "introduced"
    previous = json.loads(subprocess.check_output(["git", "show", f"{base}:{CATALOG}"]))
    if entry != previous["storage.home"]:
        raise SystemExit("storage.home is frozen. Preserve it and review a new format separately.")
    return "unchanged"


def document(home, write):
    text = DOC.read_text()
    if text.count(START) != 1 or text.count(END) != 1:
        raise SystemExit(f"{DOC} needs one generated storage.home block")
    first, rest = text.split(START)
    _, last = rest.split(END)
    rows = ["| Contract field | Compiled value |", "|---|---|"]
    for key, value in home.items():
        value = str(value).replace("|", r"\|")
        rows.append(f"| `{key}` | `{value}` |")
    updated = first + START + "\n\n" + "\n".join(rows) + "\n\n" + END + last
    if write:
        DOC.write_text(updated)
    elif updated != text:
        raise SystemExit(f"{DOC} is stale. Run python3 scripts/lints/home_contract.py --write")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="revision whose frozen contract must be preserved")
    parser.add_argument("--write", action="store_true", help="update only the documentation table")
    args = parser.parse_args()
    entry = json.loads(CATALOG.read_bytes())["storage.home"]
    status = check_base(args.base, entry)
    if entry["status"] != "frozen" or entry["file"] != "storage/home-16.json":
        raise SystemExit("expected the frozen format-16 declaration")
    raw = (CATALOG.parent / entry["file"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
        raise SystemExit("storage.home changed under its frozen digest")
    home = json.loads(raw)
    document(home, args.write)
    result = f"storage.home declaration {status}. Reads {home['read']}, writes {home['write']}."
    print(result)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as stream:
            print(result, "Binary compatibility is checked in the installed-apps job.", file=stream)


if __name__ == "__main__":
    main()
