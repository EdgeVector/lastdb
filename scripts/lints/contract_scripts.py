#!/usr/bin/env python3
"""Refuse raw Unix-socket HTTP to the node from scripts/ unless allowlisted.

Positive-path script calls must use `harness.send_unix_request` or `node.call`
(which validate each exchange against the generated contract). This lint scans
`scripts/**/*.py` for `http.client.HTTPConnection` and `socket.AF_UNIX` in
executable code (comments and string literals are ignored).

Escape hatches:
  - a path in ALLOWLIST with a reason
  - a `# contract-raw:` comment on the same line or the previous non-empty line
    (deliberate bad requests, concurrency holds, or other documented exceptions)

`scripts/harness.py` owns the checked transport. `scripts/dev/processes.py` is
stdlib-only for embedded `lastdb dev` (see that module's doc).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"

# Relative path -> reason. Keep this short; prefer `# contract-raw:` at the site.
ALLOWLIST = {
    "scripts/harness.py": "owns send_unix_request / UnixConnection",
    "scripts/dev/processes.py": "embedded lastdb dev; stdlib-only (see module doc)",
    "scripts/benchmarks/node.py": "contract_check=False for timing; still validates via lastdb_contract",
}

RAW = re.compile(r"http\.client\.HTTPConnection|socket\.AF_UNIX")
RAW_OK = re.compile(r"#\s*contract-raw:")


def strip(source: str) -> str:
    """Blank comments and string literals, keeping newlines."""
    out: list[str] = []
    i, n = 0, len(source)
    while i < n:
        c = source[i]
        if c == "#":
            j = source.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif c in "\"'":
            quote = c
            if source.startswith(quote * 3, i):
                end = source.find(quote * 3, i + 3)
                j = n if end < 0 else end + 3
                out.append("".join("\n" if ch == "\n" else " " for ch in source[i:j]))
                i = j
            else:
                j = i + 1
                while j < n:
                    if source[j] == "\\":
                        j += 2
                        continue
                    if source[j] == quote:
                        j += 1
                        break
                    j += 1
                out.append("".join("\n" if ch == "\n" else " " for ch in source[i:j]))
                i = j
        else:
            out.append(c)
            i += 1
    return "".join(out)


def marked(lines: list[str], line_no: int) -> bool:
    """True when this line or the previous non-empty line carries `# contract-raw:`."""
    idx = line_no - 1
    if 0 <= idx < len(lines) and RAW_OK.search(lines[idx]):
        return True
    prev = idx - 1
    while prev >= 0 and not lines[prev].strip():
        prev -= 1
    return prev >= 0 and bool(RAW_OK.search(lines[prev]))


def check_file(path: Path) -> list[tuple[int, str]]:
    path = path.resolve()
    rel = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.as_posix()
    if rel in ALLOWLIST:
        return []
    source = path.read_text(encoding="utf-8")
    text = strip(source)
    lines = source.splitlines()
    found: list[tuple[int, str]] = []
    for match in RAW.finditer(text):
        line = text.count("\n", 0, match.start()) + 1
        if marked(lines, line):
            continue
        snippet = lines[line - 1].strip() if line - 1 < len(lines) else ""
        found.append((line, snippet))
    return found


def run(paths: list[Path] | None = None) -> int:
    if paths:
        files = [p.resolve() for p in paths]
    else:
        if not SCRIPTS.is_dir():
            print("contract-scripts: FAIL scripts/ does not exist", file=sys.stderr)
            return 1
        files = sorted(SCRIPTS.rglob("*.py"))  # walk-ok: fixed scripts/ tree
    problems = 0
    for path in files:
        if not path.is_file() or path.suffix != ".py":
            continue
        for line, snippet in check_file(path):
            rel = path.relative_to(ROOT) if path.is_relative_to(ROOT) else path
            print(f"{rel}:{line}: raw-node-call: {snippet}")
            problems += 1
    if problems:
        print(
            "contract-scripts: FAIL "
            f"{problems} raw node call(s). Use harness.send_unix_request / node.call, "
            "or allowlist the path / mark the line with `# contract-raw: <reason>`.",
            file=sys.stderr,
        )
        return 1
    print(f"contract-scripts: OK {len(files)} files")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path, help="files to check (default: scripts/**/*.py)")
    args = parser.parse_args()
    return run(args.paths or None)


if __name__ == "__main__":
    sys.exit(main())
