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
- the schema of every `--json` type stays as it is, with
  every schema it refers to.

A new frozen command, and a new argument that is not required, are additions and need no
new number. An incompatible change fails even if an API version rises. Keep the
published command and introduce a new form. The meaning text
of an exit code and `description` text are not shapes.
"""

from __future__ import annotations

import json
from functools import lru_cache

from contract_versions import APP_DOC, OWNER_DOC, SNAP_DIR, SURFACE_SNAPSHOT, _json, _shape, git_show, json_equal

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
        if current not in schemas:
            raise SystemExit(f"::error::Frozen command JSON schema {name} cannot resolve {current}")
        if current in seen:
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
    return sorted((row.get("type"), row.get("list", False), row["document"], row.get("when"))
                  for row in command.get("json") or [])


def _failure_bindings(command: dict) -> set[tuple]:
    """An output may gain its first failure schema. A published binding stays frozen."""
    return {(row["when"], row["type"], row["document"], row["failure_type"])
            for row in command.get("json") or [] if "failure_type" in row}


def _types(command: dict):
    for row in command.get("json") or []:
        yield row["document"], row["type"]
        if "failure_type" in row:
            yield row["document"], row["failure_type"]


def _arg_changes(owner: str, before: list, after: list) -> list[str]:
    now = {arg.get("name"): arg for arg in after or []}
    found = [f"{owner}: argument {arg.get('name')}" for arg in before or [] if not json_equal(now.get(arg.get("name")), arg)]
    old = {arg.get("name") for arg in before or []}
    found += [f"{owner}: new required argument {name}" for name, arg in now.items()
              if name not in old and arg.get("required")]
    return found


def _type_changes(command: dict, base_docs, head_docs) -> list[str]:
    found = []
    for document, name in _types(command):
        before = closure(schemas_of(document, base_docs(document)), name)
        current = schemas_of(document, head_docs(document))
        after = closure(current, name) if name in current else {}
        if before and not json_equal(before, after):
            parts = sorted(part for part in before if not json_equal(after.get(part), before[part]))
            found.append(f"{_name(command)}: --json type {name} ({', '.join(parts) or 'a new schema'})")
    return found


def cli_changes(before: dict, after: dict, base_docs, head_docs) -> list[str]:
    """Everything of the base list that is gone or different. `*_docs(document)` loads a document."""
    found: list[str] = []
    if not json_equal(before.get("usage_error_exit_code"), after.get("usage_error_exit_code")):
        found.append("usage_error_exit_code")
    found += _arg_changes("lastdb", before.get("global_args"), after.get("global_args"))
    # Before the first generated relationship inventory there is no baseline.
    if "global_relations" in before and not json_equal(before["global_relations"], after.get("global_relations")):
        found.append("global argument relationships")
    now = {_key(command): command for command in after.get("commands") or []}
    for old in before.get("commands") or []:
        new = now.get(_key(old))
        if new is None:
            found.append(f"{_name(old)} (removed)")
            continue
        if not json_equal(_codes(old), _codes(new)):
            found.append(f"{_name(old)}: exit codes")
        if not json_equal(_outputs(old), _outputs(new)):
            found.append(f"{_name(old)}: --json output")
        if _failure_bindings(old) - _failure_bindings(new):
            found.append(f"{_name(old)}: --json failure output")
        if not json_equal(old.get("passes_through", False), new.get("passes_through", False)):
            found.append(f"{_name(old)}: passes_through")
        if "relations" in old:
            # New optional arguments may constrain their own use, but never change
            # the legality of a command line made entirely of published arguments.
            existing = {arg["name"] for arg in old["args"]}
            retained = [r for r in new["relations"] if r["argument"] in existing
                        and (r["kind"] != "conflicts_with" or r["target"] in existing)]
            if not json_equal(old["relations"], retained):
                found.append(f"{_name(old)}: argument relationships")
        found += _arg_changes(_name(old), old.get("args"), new.get("args"))
        found += _type_changes(old, base_docs, head_docs)
    return found


@lru_cache(maxsize=None)
def _head_doc(document: str):
    path = SNAP_DIR / DOCUMENTS[document]
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def frozen_changes(base: str) -> list[str]:
    """Report incompatible changes independently of every socket version."""
    path = SNAP_DIR / SURFACE_SNAPSHOT
    now = json.loads(path.read_text(encoding="utf-8"))["cli"]
    for command in now["commands"]:
        for document, name in _types(command):
            if document not in DOCUMENTS:
                raise SystemExit(f"::error::{_name(command)}: missing or unknown contract document {document!r}")
            closure(schemas_of(document, _head_doc(document)), name)
    prior = (_json(git_show(base, f"contracts/snapshots/{SURFACE_SNAPSHOT}")) or {}).get("cli")

    @lru_cache(maxsize=None)
    def base_docs(document: str):
        return _json(git_show(base, f"contracts/snapshots/{DOCUMENTS[document]}"))

    # Older lists omitted the owner binding for app reports. Require the
    # actual base schema and compare it, even on the first explicit binding.
    for command in (prior or {}).get("commands", []):
        for row in command.get("json") or []:
            if row.get("document") is None:
                row["document"] = "owner"
    changes = cli_changes(prior, now, base_docs, _head_doc) if prior else []
    print(f"Frozen commands: {len(now['commands'])} commands, {len(changes)} breaking changes")
    return changes
