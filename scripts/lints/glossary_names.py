#!/usr/bin/env python3
"""The sync protocol uses the words of contracts/glossary.toml and none of its retired names.

contracts/glossary.toml holds the words of the sync protocol with their meanings, the retired
names with the name to use instead, and the exceptions (one file, one retired name, a reason).
This check reads the files that its `[check] paths` select and refuses a retired name in:

- a Rust string literal that is a name (a JSON key, a serde rename, an error field, a header):
  the literal, or one of its dot-separated parts, is or holds the retired name;
- a public Rust item or field (`pub`, `pub(crate)`, ...): its name, in snake case;
- a field or variant of a Rust struct or enum that derives `Serialize` or `Deserialize`;
- a Python string literal that is a name (a JSON key the driver sends or reads).

Comment lines are not read. It is a text check: it reads names, not meanings.

It also keeps docs/glossary.md, which is written from the TOML file and never by hand:

    python3 scripts/lints/glossary_names.py               # check the names and the document
    python3 scripts/lints/glossary_names.py --write-docs  # write docs/glossary.md
"""
from fnmatch import fnmatch
from pathlib import Path
import re
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
GLOSSARY = ROOT / "contracts" / "glossary.toml"
DOC = ROOT / "docs" / "glossary.md"
LITERAL = re.compile(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'')
NAME_LITERAL = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]*$")
PUB_ITEM = re.compile(
    r"^\s*pub(?:\([^)]*\))?\s+(?:(?:async|unsafe|const|extern\s+\"C\")\s+)*"
    r"(?:fn|const|static|struct|enum|type|trait|mod)\s+(?:r#)?([A-Za-z_][A-Za-z0-9_]*)")
PUB_FIELD = re.compile(r"^\s*pub(?:\([^)]*\))?\s+(?:r#)?([a-z_][a-z0-9_]*)\s*:")
FIELD = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:r#)?([a-z_][a-z0-9_]*)\s*:[^:]")
VARIANT = re.compile(r"^\s*([A-Z][A-Za-z0-9]*)\s*(?:[,({]|$)")
SERDE = re.compile(r"#\[derive\([^)]*\b(?:Serialize|Deserialize)\b")


def snake(name):
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    return re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name).lower()


def load():
    with GLOSSARY.open("rb") as handle:
        return tomllib.load(handle)


def selected(paths):
    listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--", "*.rs", "*.py"],
                            capture_output=True, check=True).stdout.decode()
    names = [name for name in listed.split("\0") if name]
    keep = []
    for name in names:
        for pattern in paths:
            if pattern.endswith("/") and name.startswith(pattern):
                keep.append(name)
                break
            if fnmatch(name, pattern):
                keep.append(name)
                break
    return keep


def retired_in(name, retired):
    """The retired entry that `name` (a snake case name or a literal) is or holds, if any."""
    parts = name.split(".")
    for entry in retired:
        old = entry["name"]
        if old in parts or name == old:
            return entry
        if entry.get("match") != "part":
            continue
        want = old.lower().split("_")
        for part in parts:
            have = snake(part).split("_") if part != part.lower() else part.split("_")
            for start in range(len(have) - len(want) + 1):
                if have[start:start + len(want)] == want:
                    return entry
    return None


def rust_names(lines):
    """(line, kind, name) for each public item and field and each serde field and variant."""
    found = []
    serde_next = False
    depth = 0
    serde_depth = None
    serde_enum = False
    for number, line in enumerate(lines, 1):
        code = line.split("//", 1)[0]
        stripped = code.strip()
        if SERDE.search(code):
            serde_next = True
        if serde_next and re.match(r"^\s*pub(?:\([^)]*\))?\s+(struct|enum)\b|^\s*(struct|enum)\b", code):
            serde_enum = " enum " in f" {stripped} "
            if "{" in code:
                serde_depth = depth + 1
            serde_next = False
        item = PUB_ITEM.match(code)
        if item:
            found.append((number, "public item", item.group(1)))
        else:
            field = PUB_FIELD.match(code)
            if field:
                found.append((number, "public field", field.group(1)))
            elif serde_depth is not None and depth == serde_depth and not stripped.startswith("#"):
                field = FIELD.match(code)
                variant = VARIANT.match(code) if serde_enum else None
                if field:
                    found.append((number, "serde field", field.group(1)))
                elif variant:
                    found.append((number, "serde variant", variant.group(1)))
        depth += code.count("{") - code.count("}")
        if serde_depth is not None and depth < serde_depth:
            serde_depth = None
    return found


def literals(lines, comment):
    for number, line in enumerate(lines, 1):
        if line.lstrip().startswith(comment):
            continue
        code = line.split("//", 1)[0] if comment == "//" else line
        for literal in LITERAL.findall(code):
            value = literal[1:-1]
            if NAME_LITERAL.match(value):
                yield number, value


def check(glossary):
    retired = glossary["retired"]
    excepted = {(entry["path"], entry["name"]) for entry in glossary.get("exception", [])}
    used = set()
    problems = []
    for name in selected(glossary["check"]["paths"]):
        try:
            lines = (ROOT / name).read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError):
            continue
        hits = []
        if name.endswith(".rs"):
            for number, kind, ident in rust_names(lines):
                entry = retired_in(snake(ident), retired)
                if entry:
                    hits.append((number, kind, ident, entry))
            for number, value in literals(lines, "//"):
                entry = retired_in(value, retired)
                if entry:
                    hits.append((number, "name literal", value, entry))
        else:
            for number, value in literals(lines, "#"):
                entry = retired_in(value, retired)
                if entry:
                    hits.append((number, "name literal", value, entry))
        for number, kind, what, entry in hits:
            key = (name, entry["name"])
            if key in excepted:
                used.add(key)
                continue
            problems.append(f"{name}:{number}: {kind} `{what}` uses the retired name "
                            f"`{entry['name']}`; use {entry['use']}")
    for path, old in sorted(excepted - used):
        problems.append(f"contracts/glossary.toml: the exception for `{old}` in {path} matches "
                        "nothing; remove it")
    return problems


def document(glossary):
    out = [
        "# Glossary of the sync protocol",
        "",
        "<!-- Written by scripts/lints/glossary_names.py --write-docs from contracts/glossary.toml."
        " Do not edit. -->",
        "",
        "The words of the LastDB sync protocol: the relay, the signed log, the stored sync rows and"
        " their drivers. CI (`glossary names`) refuses a retired name in the protocol code.",
        "",
        "## Words",
        "",
        "| Word | Meaning |",
        "|---|---|",
    ]
    out += [f"| `{w['name']}` | {w['meaning']} |" for w in glossary["word"]]
    out += ["", "## Retired names", "", "| Retired | Use |", "|---|---|"]
    out += [f"| `{r['name']}` | {r['use']} |" for r in glossary["retired"]]
    exceptions = glossary.get("exception", [])
    if exceptions:
        out += ["", "## Exceptions", "", "| File | Name | Reason |", "|---|---|---|"]
        out += [f"| `{e['path']}` | `{e['name']}` | {e['reason']} |" for e in exceptions]
    return "\n".join(out) + "\n"


def main():
    glossary = load()
    text = document(glossary)
    if "--write-docs" in sys.argv[1:]:
        DOC.write_text(text, encoding="utf-8")
        print(f"wrote {DOC.relative_to(ROOT)}")
        return 0
    problems = check(glossary)
    if not DOC.exists() or DOC.read_text(encoding="utf-8") != text:
        problems.append("docs/glossary.md is not the document contracts/glossary.toml writes; run "
                        "python3 scripts/lints/glossary_names.py --write-docs")
    for problem in problems:
        print(problem)
    if problems:
        print(f"glossary names: {len(problems)} problem(s)", file=sys.stderr)
        return 1
    print("glossary names: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
