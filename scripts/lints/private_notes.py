"""Public text does not name people, private records, or particular machines or installs.

This repository is public. A reader cannot open the maintainers' private notes and does not
know their machines, so a tracked text file states the rule itself instead of citing them.
`source_lints.py` runs this check. The patterns are written so that this file does not match
them, and no file is exempt by name.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

SKIP_DIRS = ("vendor/", "target/", ".claude/worktrees/")
LOCKFILES = ("Cargo.lock", "bun.lock", "package-lock.json")
RECORD_KINDS = "decision|design|papercut|closeout|checkpoint|reference"
RULES = (
    ("a maintainer's name", re.compile(r"\b" "To" r"m\b")),
    (
        "a private record id",
        re.compile(
            rf"(?<![\w-])(?:{RECORD_KINDS})(?:-[A-Za-z0-9_]+)*?"
            r"(?:-20\d\d-\d\d-\d\d(?!\d)|-20\d{6}(?![\w-]))"
        ),
    ),
    (
        "a particular machine or install",
        re.compile(
            r"\balpha\s+(?:install|user\b)|\bthe\s+primary\s+and\b|\bno\s+primary\s+access\b",
            re.IGNORECASE,
        ),
    ),
)
ADVICE = (
    "This repository is public. State the rule itself and, if a reader needs more, point at a "
    "public doc in this repository. For a machine or an install, say \"a real home\", "
    "\"existing installs\" or \"the maintainers' node\"."
)


def _text_lines(path: Path) -> list[str]:
    """The lines of a tracked text file; nothing for a binary file or a non-file."""
    if not path.is_file():
        return []
    raw = path.read_bytes()
    if b"\0" in raw:
        return []
    try:
        return raw.decode("utf-8").splitlines()
    except UnicodeDecodeError:
        return []


def check_private_notes(repo: Path, tracked: list[str]) -> bool:
    hits: list[str] = []
    for rel in tracked:
        if rel.startswith(SKIP_DIRS) or rel.rsplit("/", 1)[-1] in LOCKFILES:
            continue
        for number, line in enumerate(_text_lines(repo / rel), 1):
            for what, pattern in RULES:
                match = pattern.search(line)
                if match:
                    hits.append(f"lint-private-notes: FAIL — {rel}:{number} has {what}: `{match.group(0)}`")
    if hits:
        print("\n".join(hits), file=sys.stderr)
        print(ADVICE, file=sys.stderr)
        return False
    print("lint-private-notes: ok — no names, private record ids or particular installs in tracked text")
    return True
