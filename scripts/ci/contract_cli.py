#!/usr/bin/env python3
"""The frozen command list of the contracts gate (`scripts/ci/check_contracts.py`).

`cli` in `contracts/snapshots/lastdb-api-surface.json` lists the commands that other
programs call: an app, an installer, a CI job, and another LastDB build during an upgrade.
The `contracts` job writes it from the clap definitions of the build
(`lastdb __frozen-commands`, `lastdb_node/src/bin/lastdb/cli_defs/frozen.rs`).

The list follows rule 2 of `scripts/ci/contract_versions.py`, because a caller is released
apart from the build it calls. What exists at the base commit never changes:

- a frozen command stays, with its exit codes, its `--json` types and whether it hands over
  to another program;
- every argument of a frozen command stays as it is (name, kind, place, required,
  repeatable, allowed values), and so does every global argument of `lastdb`;
- the schema of every `--json` type that a contract document holds stays as it is, with
  every schema it refers to.

A new frozen command, and a new argument that is not required, are additions and need no
new number. Any other difference needs a higher `APP_API_VERSION`: that is the number an
outside caller checks, and `API_VERSION` promises nothing across builds. The meaning text
of an exit code and `description` text are not shapes.
"""

from __future__ import annotations

import json

from contract_versions import (
    APP_DOC, NUMBERS, OWNER_DOC, SNAP_DIR, SURFACE_SNAPSHOT, _json, _shape, base_number, git_show,
    head_number,
)

FREEZE_NUMBER = "APP_API_VERSION"
LABEL = "Frozen commands"
# The contract document that holds a `--json` type, by the name the frozen list gives it.
DOCUMENTS = {
    "owner": OWNER_DOC,
    "app": APP_DOC,
    "cloud": "lastdb-cloud.openapi.json",
    "home": "disk-format.manifest.json",
}


def schemas_of(document: str, doc) -> dict:
    """The named schemas of one contract document."""
    if not isinstance(doc, dict):
        return {}
    if document == "home":
        return doc.get("schemas") or {}
    return (doc.get("components") or {}).get("schemas") or {}


def _refs(node, found: set[str]) -> None:
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str):
            found.add(ref.rsplit("/", 1)[-1])
        for value in node.values():
            _refs(value, found)
    elif isinstance(node, list):
        for value in node:
            _refs(value, found)


def closure(schemas: dict, name: str) -> dict:
    """The schema `name` and every schema it refers to, without `description` text."""
    seen: dict = {}
    todo = [name]
    while todo:
        current = todo.pop()
        if current in seen or current not in schemas:
            continue
        seen[current] = _shape(schemas[current])
        found: set[str] = set()
        _refs(schemas[current], found)
        todo += sorted(found)
    return seen


def _key(command: dict) -> tuple[str, str]:
    return command.get("program", ""), command.get("path", "")


def _name(command: dict) -> str:
    return f"{command.get('program')} {command.get('path')}"


def _codes(command: dict) -> list:
    return sorted(row.get("code") for row in command.get("exit_codes") or [])


def _outputs(command: dict) -> list[tuple]:
    return sorted((row.get("type"), bool(row.get("list")), row.get("document") or "", row.get("when"))
                  for row in command.get("json") or [])


def _arg_changes(owner: str, before: list, after: list) -> list[str]:
    now = {arg.get("name"): arg for arg in after or []}
    found = [f"{owner}: argument {arg.get('name')}" for arg in before or [] if now.get(arg.get("name")) != arg]
    old = {arg.get("name") for arg in before or []}
    found += [f"{owner}: new required argument {name}" for name, arg in now.items()
              if name not in old and arg.get("required")]
    return found


def _type_changes(command: dict, base_docs, head_docs) -> list[str]:
    found = []
    for row in command.get("json") or []:
        document, name = row.get("document"), row.get("type")
        if document not in DOCUMENTS:
            continue
        before = closure(schemas_of(document, base_docs(document)), name)
        after = closure(schemas_of(document, head_docs(document)), name)
        if before and before != after:
            parts = sorted(part for part in before if after.get(part) != before[part])
            found.append(f"{_name(command)}: --json type {name} ({', '.join(parts) or 'a new schema'})")
    return found


def cli_changes(before: dict, after: dict, base_docs, head_docs) -> list[str]:
    """Everything of the base list that is gone or different. `*_docs(document)` loads a document."""
    found: list[str] = []
    if before.get("usage_error_exit_code") != after.get("usage_error_exit_code"):
        found.append("usage_error_exit_code")
    found += _arg_changes("lastdb", before.get("global_args"), after.get("global_args"))
    now = {_key(command): command for command in after.get("commands") or []}
    for old in before.get("commands") or []:
        new = now.get(_key(old))
        if new is None:
            found.append(f"{_name(old)} (removed)")
            continue
        if _codes(old) != _codes(new):
            found.append(f"{_name(old)}: exit codes")
        if _outputs(old) != _outputs(new):
            found.append(f"{_name(old)}: --json output")
        if bool(old.get("passes_through")) != bool(new.get("passes_through")):
            found.append(f"{_name(old)}: passes_through")
        found += _arg_changes(_name(old), old.get("args"), new.get("args"))
        found += _type_changes(old, base_docs, head_docs)
    return found


def _head_doc(document: str):
    path = SNAP_DIR / DOCUMENTS[document]
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def check_cli(base: str) -> tuple[str, str, int, bool, str]:
    """(label, number, rule, ok, note): the frozen list of the head against the base commit."""
    path = SNAP_DIR / SURFACE_SNAPSHOT
    now = (json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}).get("cli")
    prior = (_json(git_show(base, f"contracts/snapshots/{SURFACE_SNAPSHOT}")) or {}).get("cli")
    row = (LABEL, FREEZE_NUMBER, 2)
    if not isinstance(now, dict) or not now.get("commands"):
        print(f"::error::{LABEL}: contracts/snapshots/{SURFACE_SNAPSHOT} has no `cli` list. "
              "Run: python3 scripts/ci/sync_contracts.py --from-run <run_id>")
        return (*row, False, "no frozen list")
    count = len(now["commands"])
    if not isinstance(prior, dict):
        print(f"{LABEL}: {count} commands (first baseline)")
        return (*row, True, f"{count} commands (first baseline)")

    def base_docs(document: str):
        return _json(git_show(base, f"contracts/snapshots/{DOCUMENTS[document]}"))

    changed = cli_changes(prior, now, base_docs, _head_doc)
    if not changed:
        print(f"{LABEL}: {count} commands, nothing that exists changed")
        return (*row, True, f"{count} commands")
    shown = "; ".join(changed[:12]) + (f" and {len(changed) - 12} more" if len(changed) > 12 else "")
    head, before = head_number(FREEZE_NUMBER), base_number(FREEZE_NUMBER, base)
    if head is not None and before is not None and head > before:
        print(f"{LABEL}: {FREEZE_NUMBER} {before} -> {head} with {shown}")
        return (*row, True, f"{FREEZE_NUMBER} {before} -> {head}")
    print(
        f"::error::{LABEL}: a frozen command changed or went away, and other programs call it. "
        "Leave what exists as it is: add a new command, or a new argument that is not required. "
        f"A change needs a higher {FREEZE_NUMBER} ({NUMBERS[FREEZE_NUMBER][0]}), which every app "
        f"and SDK follows. Changed: {shown}"
    )
    return (*row, False, f"a frozen command changed, {FREEZE_NUMBER} still {head}")
