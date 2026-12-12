#!/usr/bin/env python3
"""Refuse untyped request and reply JSON where the socket API is served and called.

The LastDB socket API has one contract: the types of `contracts/lastdb_api`. The server
(`lastdb_node/src/exec`, `lastdb_node/src/lastdb_uds`), the CLI (`lastdb_node/src/bin/lastdb`)
and the Rust client (`lastdb_app_client/src`) send and receive those types and nothing else.
This lint refuses, in those directories:

  json-macro    any `json!` / `serde_json::json!` call. Build a contract type instead.
  value-decode  wire bytes decoded into `serde_json::Value` (`from_slice::<Value>`,
                `from_str::<Value>`, `from_reader`, `from_value`, `.json::<Value>()`, or a
                `let x: Value = ...` that decodes). Decode into the contract type.
  value-sig     a function whose parameters or return type name `serde_json::Value`: such a
                function takes or produces an untyped document.
  value-field   a field of type `serde_json::Value` (or a container of it) in a struct or
                enum that derives `Serialize` or `Deserialize`.
  value-alias   a type alias that names `serde_json::Value`.
  local-wire    a struct or enum that derives `Serialize` or `Deserialize` and is named
                `*Request`, `*Reply`, `*Response`, `*Body` or `*Item`: a local copy of a
                request or reply type; or `*Json`, `*Report` or `*Output`: a local CLI
                `--json` output. Use the contract type (`contracts/lastdb_api/src/cli`).

Record field values are the one place the contract holds `serde_json::Value`. They are
allowed only as the contract type `FieldValues` (a map of field name to value), which this
lint does not match because it is a different name. A bare `Map<String, Value>` is not
allowed: wrap it in `FieldValues`.

One more kind of open JSON is not a request or reply: a user's draft schema that the
`lastdb app plan` / `recommend` / `review` advisor reads before it is a declaration (it may
lack `record_keys` and may carry install options). It is named by exactly one type alias,
`DraftDocument = serde_json::Value`, and the value-alias rule accepts an alias with that
name and no other (OPEN_JSON_ALIASES). Signatures that use the alias name do not name
`Value`, so no other rule needs an exception.

There is no allowlist and no escape comment for the Rust rules. Comments and string
literals are ignored. A file that imports a different type named `Value` (for
example `toml::Value`) is checked only for the rules that do not depend on that name.

Python scripts under `scripts/` are checked by `contract_scripts.py` (raw Unix
HTTP to the node must go through the harness unless allowlisted). `main()` here
runs that check after the Rust rules so CI keeps one entry point.
"""
from __future__ import annotations

import argparse
import importlib.util
import re
import sys
from pathlib import Path

_SCRIPTS_LINT = importlib.util.spec_from_file_location(
    "contract_scripts", Path(__file__).resolve().with_name("contract_scripts.py"))
contract_scripts = importlib.util.module_from_spec(_SCRIPTS_LINT)
_SCRIPTS_LINT.loader.exec_module(contract_scripts)

ROOT = Path(__file__).resolve().parents[2]
DIRS = (
    "lastdb_node/src/exec",
    "lastdb_node/src/lastdb_uds",
    "lastdb_node/src/bin/lastdb",
    "lastdb_app_client/src",
)
WIRE_SUFFIXES = ("Request", "Reply", "Response", "Body", "Item", "Json", "Report", "Output")
# Type alias names that may name `serde_json::Value`. See the docstring.
OPEN_JSON_ALIASES = frozenset({"DraftDocument"})

JSON_MACRO = re.compile(r"(?<![A-Za-z0-9_])json!\s*[\(\[\{]")
VALUE = r"(?:serde_json::)?\bValue\b"
VALUE_RE = re.compile(VALUE)
DECODE_TURBOFISH = re.compile(
    r"\bfrom_(?:slice|str|reader|value|bytes)\s*::\s*<\s*(?:_\s*,\s*)?" + VALUE
    + r"|\.json\s*::\s*<\s*" + VALUE
)
LET_VALUE = re.compile(r"\blet\s+(?:mut\s+)?\w+\s*:\s*" + VALUE + r"\s*=")
DECODE_CALL = re.compile(r"\bfrom_(?:slice|str|reader|value|bytes)\s*[\(:]|\.json\s*\(")
TYPE_ALIAS = re.compile(r"\btype\s+(\w+)\s*(?:<[^=;]*>)?\s*=\s*([^;]*);")
FN_HEAD = re.compile(r"\bfn\s+(\w+)\s*")
ITEM_HEAD = re.compile(r"\b(struct|enum)\s+(\w+)")
DERIVE_WIRE = re.compile(r"\bderive\s*\([^)]*\b(?:Serialize|Deserialize)\b")
OTHER_VALUE_IMPORT = re.compile(r"\buse\s+(?!serde_json\b)[\w:]+::(?:Value\b|\{[^}]*\bValue\b[^}]*\})")
SERDE_VALUE_IMPORT = re.compile(r"\buse\s+serde_json::(?:Value\b|\{[^}]*\bValue\b[^}]*\})")


def strip(source: str) -> str:
    """Blank out comments, string literals and char literals, keeping every newline."""
    out = []
    i, n = 0, len(source)
    while i < n:
        c = source[i]
        nxt = source[i + 1] if i + 1 < n else ""
        if c == "/" and nxt == "/":
            j = source.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
        elif c == "/" and nxt == "*":
            depth, j = 1, i + 2
            while j < n and depth:
                if source.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif source.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out.append(_blank(source[i:j]))
            i = j
        elif c == "r" and re.match(r'r#*"', source[i:i + 260]) and (
            not _ident_char(source, i - 1) or (source[i - 1] == "b" and not _ident_char(source, i - 2))
        ):
            hashes = re.match(r"r(#*)\"", source[i:]).group(1)
            end = source.find('"' + hashes, i + 2 + len(hashes))
            j = n if end < 0 else end + 1 + len(hashes)
            out.append('""' + _blank(source[i + 2:j]))
            i = j
        elif c == "b" and nxt == '"' and not _ident_char(source, i - 1):
            j = _string_end(source, i + 1)
            out.append('""' + _blank(source[i + 2:j]))
            i = j
        elif c == '"':
            j = _string_end(source, i)
            out.append('""' + _blank(source[i + 1:j]))
            i = j
        elif c == "'":
            m = re.match(r"'(?:\\.|\\u\{[0-9a-fA-F]+\}|[^'\\\n])'", source[i:])
            if m:
                out.append(" " * len(m.group(0)))
                i += len(m.group(0))
            else:  # a lifetime
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _ident_char(source: str, index: int) -> bool:
    return index >= 0 and (source[index].isalnum() or source[index] == "_")


def _string_end(source: str, start: int) -> int:
    j = start + 1
    while j < len(source):
        if source[j] == "\\":
            j += 2
            continue
        if source[j] == '"':
            return j + 1
        j += 1
    return len(source)


def _blank(text: str) -> str:
    return "".join("\n" if ch == "\n" else " " for ch in text)


def balanced(text: str, start: int, open_ch: str, close_ch: str) -> int:
    """Index just past the bracket that closes the one at `start`."""
    depth = 0
    for j in range(start, len(text)):
        if text[j] == open_ch:
            depth += 1
        elif text[j] == close_ch:
            depth -= 1
            if depth == 0:
                return j + 1
    return len(text)


def attributes_before(text: str, index: int) -> str:
    """The outer attributes (`#[...]`) right before an item keyword, visibility skipped."""
    j = index
    head = text[:j]
    vis = re.search(r"(?:pub(?:\s*\([^)]*\))?\s+)$", head)
    if vis:
        j = vis.start()
    attrs = []
    while True:
        k = j
        while k > 0 and text[k - 1].isspace():
            k -= 1
        if k == 0 or text[k - 1] != "]":
            break
        depth, m = 0, k - 1
        while m >= 0:
            if text[m] == "]":
                depth += 1
            elif text[m] == "[":
                depth -= 1
                if depth == 0:
                    break
            m -= 1
        if m <= 0 or text[m - 1] != "#":
            break
        attrs.append(text[m - 1:k])
        j = m - 1
    return " ".join(reversed(attrs))


def line_of(text: str, index: int) -> int:
    return text.count("\n", 0, index) + 1


def check_file(path: Path) -> list[tuple[int, str, str]]:
    source = path.read_text(encoding="utf-8")
    text = strip(source)
    lines = source.splitlines()
    found: list[tuple[int, str, str]] = []
    # `Value` is serde_json's unless the file imports another type of that name.
    value_is_serde = bool(SERDE_VALUE_IMPORT.search(text)) or not OTHER_VALUE_IMPORT.search(text)

    def report(index: int, rule: str) -> None:
        line = line_of(text, index)
        snippet = lines[line - 1].strip() if line - 1 < len(lines) else ""
        found.append((line, rule, snippet))

    def names_value(fragment: str) -> bool:
        if "serde_json::Value" in re.sub(r"\s+", "", fragment):
            return True
        return value_is_serde and bool(VALUE_RE.search(fragment))

    for m in JSON_MACRO.finditer(text):
        report(m.start(), "json-macro")

    if value_is_serde:
        for m in DECODE_TURBOFISH.finditer(text):
            report(m.start(), "value-decode")
    else:
        for m in re.finditer(r"\bfrom_(?:slice|str|reader|value|bytes)\s*::\s*<\s*(?:_\s*,\s*)?serde_json::Value", text):
            report(m.start(), "value-decode")
    for m in LET_VALUE.finditer(text):
        if not names_value(m.group(0)):
            continue
        end = text.find(";", m.end())
        statement = text[m.end(): len(text) if end < 0 else end]
        if DECODE_CALL.search(statement) or JSON_MACRO.search(statement):
            report(m.start(), "value-decode")

    for m in TYPE_ALIAS.finditer(text):
        if m.group(1) not in OPEN_JSON_ALIASES and names_value(m.group(2)):
            report(m.start(), "value-alias")

    for m in FN_HEAD.finditer(text):
        j = m.end()
        if j < len(text) and text[j] == "<":
            j = balanced(text, j, "<", ">")
        while j < len(text) and text[j].isspace():
            j += 1
        if j >= len(text) or text[j] != "(":
            continue
        params_end = balanced(text, j, "(", ")")
        stop = len(text)
        for ch in ("{", ";"):
            k = text.find(ch, params_end)
            if 0 <= k < stop:
                stop = k
        tail = text[params_end:stop]
        where = re.search(r"\bwhere\b", tail)
        returns = tail[: where.start()] if where else tail
        if names_value(text[j:params_end]) or names_value(returns):
            report(m.start(), "value-sig")

    for m in ITEM_HEAD.finditer(text):
        kind, name = m.group(1), m.group(2)
        attrs = attributes_before(text, m.start())
        if not DERIVE_WIRE.search(attrs):
            continue
        if name.endswith(WIRE_SUFFIXES):
            report(m.start(), "local-wire")
        j = m.end()
        if j < len(text) and text[j] == "<":
            j = balanced(text, j, "<", ">")
        k = j
        while k < len(text) and text[k] not in "{(;":
            k += 1
        if k >= len(text) or text[k] == ";":
            continue
        body = text[k: balanced(text, k, text[k], "}" if text[k] == "{" else ")")]
        if names_value(body):
            report(m.start(), "value-field")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path, help="files to check (default: the four directories)")
    args = parser.parse_args()
    files: list[Path] = []
    if args.paths:
        files = [p.resolve() for p in args.paths]
    else:
        for directory in DIRS:
            base = ROOT / directory
            if not base.is_dir():
                print(f"contract-use: FAIL {directory} does not exist", file=sys.stderr)
                return 1
            files += sorted(base.rglob("*.rs"))  # walk-ok: four fixed repo source directories
    problems = 0
    for path in files:
        for line, rule, snippet in check_file(path):
            rel = path.relative_to(ROOT) if path.is_relative_to(ROOT) else path
            print(f"{rel}:{line}: {rule}: {snippet}")
            problems += 1
    if problems:
        print(
            f"contract-use: FAIL {problems} untyped request/reply use(s). Send and receive the "
            "types of contracts/lastdb_api; record field values are FieldValues. "
            "See the docstring of scripts/lints/contract_use.py for each rule.",
            file=sys.stderr,
        )
        return 1
    print(f"contract-use: OK {len(files)} files")
    if args.paths:
        return 0
    return contract_scripts.run()


if __name__ == "__main__":
    sys.exit(main())
