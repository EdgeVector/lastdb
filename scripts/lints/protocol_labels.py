#!/usr/bin/env python3
"""The label strings of the unified protocol are written in the contract crates and nowhere else.

A label (`log.data`, `key.read`, `cloud.request`, ...) is a byte of the format: the signature of a
frame, a derived key and a request signature all cover it. The contract crates under `contracts/`
define each label once (`mutation_log::labels`, `unified_crypto`, `relay_protocol::REQUEST_LABEL`, `lastdb_cloud_api::auth::REGISTER_LABEL`).
A Rust or Python file outside `contracts/` that writes one as a string literal holds a second copy
of the format, which is how a script or a program comes to sign or read bytes by hand.

This check reads every tracked `.rs` and `.py` file outside `contracts/` and fails when a string
literal on a code line holds a label. A comment line is not read. `ALLOW` names the files that
may hold one, each with its reason. Today that is this file alone: a script that prints a label
prints the one a program reported. Documents (`docs/`, `*.md`) are not read: they explain the format and define nothing.

The same holds for the bytes of the store files a snapshot uploads (`contracts/disk_format`):
the key labels of the store, the magics of its files, the marker and its file names. `STORE`
lists them; a Rust or Python file outside `contracts/` names them through the constants of
`disk_format`, and a script asks a program for them.

It is a text check. It does not prove that no file builds a frame by another route; it stops the
copy that every hand-made frame needs first.
"""
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
LABELS = ("log.create", "log.grant", "log.data", "log.proposal", "log.heads", "log.snapshot",
          "key.read", "db.salt", "seal.to-key", "cloud.request", "cloud.register")
# The store bytes of a snapshot (`disk_format::crypto`, `disk_format::binary`, `disk_format::layout`,
# `disk_format::versions`).
STORE = ("store.records", "store.blobs", "store.content", "store.file-refs", "store.block", "key.blob", "key.blob-nonce", "key.blind",
         "LDBSTORE", "LDBCUR", "LDBF", "LDBRUN", "LDRCAS1", "LDRCLN1", "lastdb-store", "LDBSEG01")
LABEL = re.compile(r"(?<![\w.-])(?:" + "|".join(re.escape(label) for label in LABELS + STORE) + r")(?![\w-])")
LITERAL = re.compile(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'')
# path -> why a label literal may stand there.
ALLOW = {
    "scripts/lints/protocol_labels.py": "this check names the labels it looks for",
}


def tracked():
    listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--", "*.rs", "*.py"],
                            capture_output=True, check=True).stdout.decode()
    return [name for name in listed.split("\0") if name and not name.startswith("contracts/")]


def hits(name):
    comment = "//" if name.endswith(".rs") else "#"
    try:
        lines = (ROOT / name).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []
    found = []
    for number, line in enumerate(lines, 1):
        if line.lstrip().startswith(comment):
            continue
        for literal in LITERAL.findall(line):
            if LABEL.search(literal):
                found.append((number, line.strip()))
                break
    return found


def main():
    failed, used = [], set()
    for name in tracked():
        found = hits(name)
        if not found:
            continue
        if name in ALLOW:
            used.add(name)
            continue
        failed += [f"{name}:{number}: {line[:160]}" for number, line in found]
    stale = sorted(set(ALLOW) - used - {"scripts/lints/protocol_labels.py"})
    if failed or stale:
        for line in failed:
            print(line, file=sys.stderr)
        for name in stale:
            print(f"{name}: is in ALLOW and holds no label literal; remove it", file=sys.stderr)
        print(f"protocol-labels: FAIL {len(failed)} label literal(s) outside contracts/. Use the constant of the "
              "contract crate, or call frame-tool from a script.", file=sys.stderr)
        return 1
    print(f"protocol-labels: OK ({len(LABELS)} labels, {len(STORE)} store names, {len(ALLOW)} allowed file(s))")
    return 0


if __name__ == "__main__":
    sys.exit(main())
