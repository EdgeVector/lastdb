#!/usr/bin/env python3
"""Fail when a node built from this commit would not work against the deployed LastDB Cloud.

The Cloud API contract is one generated document, `contracts/snapshots/lastdb-cloud.openapi.json`.
LastDB Cloud's `prod-relay-source` branch names the source revision deployed to PROD, and its
fold gitlink names the lastdb commit that revision was built against. This check compares the
document at HEAD with the document at that commit, for the routes that deployment serves:

- a request body this commit sends must be one the deployed service accepts;
- a 2xx reply the deployed service sends must be one this commit decodes.

It does not compare refusals: a non-2xx body that is not the contract's closed error type decodes
as the undeclared refusal, which is a declared outcome. It does not cover the app registry or the
signed index routes, which are released apart from that deployment.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from protocol_pin.github_source import (  # noqa: E402
    DEPLOYED_SOURCE_REF,
    SNAPSHOT,
    deployed_source_sha,
    git_run,
    pin_sha,
    verify_untrusted_fork_pr,
)

# Route prefixes served by the deployment that `prod-relay-source` names.
DEPLOYED_PREFIXES = ("/api/", "/mailbox/", "/m/", "/d/", "/v1/usage")
METHODS = ("get", "put", "post", "delete", "patch")
BOUNDS = ("minimum", "maximum", "minLength", "maxLength", "pattern", "minItems", "maxItems")
FIX = (
    "Deploy the LastDB Cloud change that serves the new shape first, or keep this commit "
    "sending and reading the shape the deployed service speaks."
)


class Side:
    """One OpenAPI document and a label for messages."""

    def __init__(self, doc: dict, label: str) -> None:
        self.doc = doc
        self.label = label

    def resolve(self, schema: object) -> tuple[dict, str]:
        name = ""
        hops = 0
        while isinstance(schema, dict) and "$ref" in schema and hops < 32:
            name = str(schema["$ref"]).rsplit("/", 1)[-1]
            schema = self.doc.get("components", {}).get("schemas", {}).get(name, {})
            hops += 1
        return (schema if isinstance(schema, dict) else {}), name


def _types(schema: dict) -> set[str]:
    kind = schema.get("type")
    if isinstance(kind, list):
        return set(kind)
    return {kind} if isinstance(kind, str) else set()


def _alternatives(schema: dict) -> list[object]:
    for key in ("oneOf", "anyOf"):
        if isinstance(schema.get(key), list):
            return list(schema[key])
    return [schema]


def _limited_to(schema: dict) -> list | None:
    if "enum" in schema:
        return list(schema["enum"])
    return [schema["const"]] if "const" in schema else None


def accepts(sender: Side, sent: object, receiver: Side, read: object, where: str, seen: frozenset) -> list[str]:
    """Reasons `receiver` would refuse a value `sender` may produce. Empty when it accepts all."""
    s_schema, s_name = sender.resolve(sent)
    r_schema, r_name = receiver.resolve(read)
    if s_name and r_name:
        if (s_name, r_name) in seen:
            return []
        seen = seen | {(s_name, r_name)}
    s_alts, r_alts = _alternatives(s_schema), _alternatives(r_schema)
    if len(s_alts) > 1 or len(r_alts) > 1:
        errors: list[str] = []
        for index, alt in enumerate(s_alts):
            if all(accepts(sender, alt, receiver, other, where, seen) for other in r_alts):
                errors.append(f"{where}: no alternative of {receiver.label} accepts alternative {index} of {sender.label}")
        return errors

    errors = []
    s_types, r_types = _types(s_schema), _types(r_schema)
    if "number" in r_types:
        r_types = r_types | {"integer"}
    if r_types and not (s_types and s_types <= r_types):
        return [f"{where}: {sender.label} type {sorted(s_types) or 'any'} is not within {receiver.label} type {sorted(r_types)}"]
    r_enum = _limited_to(r_schema)
    if r_enum is not None:
        s_enum = _limited_to(s_schema)
        if s_enum is None:
            errors.append(f"{where}: {receiver.label} accepts only {r_enum}; {sender.label} is not limited")
        else:
            extra = [value for value in s_enum if value not in r_enum]
            if extra:
                errors.append(f"{where}: {sender.label} may send {extra}, which {receiver.label} refuses")
    for key in BOUNDS:
        if key in r_schema and s_schema.get(key) != r_schema[key]:
            errors.append(f"{where}: {key} is {s_schema.get(key)!r} for {sender.label} and {r_schema[key]!r} for {receiver.label}")

    s_props = s_schema.get("properties") if isinstance(s_schema.get("properties"), dict) else {}
    r_props = r_schema.get("properties") if isinstance(r_schema.get("properties"), dict) else {}
    r_extra = r_schema.get("additionalProperties")
    for name, prop in s_props.items():
        if name in r_props:
            errors.extend(accepts(sender, prop, receiver, r_props[name], f"{where}.{name}", seen))
        elif r_extra is False:
            errors.append(f"{where}.{name}: {sender.label} may send it and {receiver.label} refuses unknown fields")
        elif isinstance(r_extra, dict):
            errors.extend(accepts(sender, prop, receiver, r_extra, f"{where}.{name}", seen))
    s_required = set(s_schema.get("required", []))
    for name in r_schema.get("required", []):
        if name not in s_required:
            errors.append(f"{where}.{name}: {receiver.label} requires it and {sender.label} may omit it")
    s_extra = s_schema.get("additionalProperties")
    if isinstance(s_extra, dict):
        if isinstance(r_extra, dict):
            errors.extend(accepts(sender, s_extra, receiver, r_extra, f"{where}.*", seen))
        elif r_extra is False:
            errors.append(f"{where}.*: {sender.label} sends a map and {receiver.label} refuses unknown fields")
    if isinstance(s_schema.get("items"), dict) and isinstance(r_schema.get("items"), dict):
        errors.extend(accepts(sender, s_schema["items"], receiver, r_schema["items"], f"{where}[]", seen))
    return errors


def _operations(doc: dict) -> dict[tuple[str, str], dict]:
    found: dict[tuple[str, str], dict] = {}
    for path, item in doc.get("paths", {}).items():
        if not path.startswith(DEPLOYED_PREFIXES) or not isinstance(item, dict):
            continue
        for method in METHODS:
            if isinstance(item.get(method), dict):
                found[(method.upper(), path)] = item[method]
    return found


def _json_schema(holder: object) -> object | None:
    if not isinstance(holder, dict):
        return None
    media = holder.get("content", {}).get("application/json")
    return media.get("schema") if isinstance(media, dict) else None


def compare(deployed_doc: dict, head_doc: dict) -> tuple[list[str], list[str]]:
    """(errors, notices) for the deployed routes of the two documents."""
    deployed, head = Side(deployed_doc, "the deployed cloud"), Side(head_doc, "this commit")
    old_ops, new_ops = _operations(deployed_doc), _operations(head_doc)
    errors: list[str] = []
    notices: list[str] = []
    for key in sorted(new_ops.keys() - old_ops.keys()):
        notices.append(f"{key[0]} {key[1]}: not in the deployed contract; the deployed cloud may not serve it yet")
    for key in sorted(old_ops.keys() - new_ops.keys()):
        notices.append(f"{key[0]} {key[1]}: in the deployed contract, removed by this commit")
    for key in sorted(new_ops.keys() & old_ops.keys()):
        where = f"{key[0]} {key[1]}"
        old_op, new_op = old_ops[key], new_ops[key]
        sent, read = _json_schema(new_op.get("requestBody")), _json_schema(old_op.get("requestBody"))
        if sent is not None and read is not None:
            errors.extend(accepts(head, sent, deployed, read, f"{where} request", frozenset()))
        elif (sent is None) != (read is None):
            errors.append(f"{where} request: this commit and the deployed cloud do not agree that there is a JSON body")
        old_replies = old_op.get("responses", {})
        new_replies = new_op.get("responses", {})
        for status in sorted(old_replies):
            if not re.fullmatch(r"2\d\d", str(status)):
                continue
            if status not in new_replies:
                errors.append(f"{where} reply {status}: the deployed cloud sends it and this commit does not declare it")
                continue
            sent, read = _json_schema(old_replies[status]), _json_schema(new_replies[status])
            if sent is not None and read is not None:
                errors.extend(accepts(deployed, sent, head, read, f"{where} reply {status}", frozenset()))
            elif (sent is None) != (read is None):
                errors.append(f"{where} reply {status}: one side has a JSON body and the other has none")
    return list(dict.fromkeys(errors)), notices


def _load(text: str, what: str) -> dict:
    try:
        doc = json.loads(text)
    except ValueError as exc:
        raise SystemExit(f"cloud-protocol-pin: {what} is not JSON: {exc}") from None
    if not isinstance(doc, dict) or not isinstance(doc.get("paths"), dict):
        raise SystemExit(f"cloud-protocol-pin: {what} is not an OpenAPI document")
    return doc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployed-snapshot", type=Path, help="compare with this file instead of resolving the deployed pin")
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[2]
    head_doc = _load((repo / SNAPSHOT).read_text(encoding="utf-8"), SNAPSHOT)
    if args.deployed_snapshot is not None:
        deployed_doc = _load(args.deployed_snapshot.read_text(encoding="utf-8"), str(args.deployed_snapshot))
        origin = str(args.deployed_snapshot)
    else:
        if verify_untrusted_fork_pr(repo):
            return
        source_sha = deployed_source_sha()
        sha = pin_sha(source_sha)
        if git_run(repo, "cat-file", "-e", f"{sha}^{{commit}}").returncode != 0:
            fetch = git_run(repo, "fetch", "--depth", "1", "origin", sha)
            if fetch.returncode != 0:
                raise SystemExit(f"could not fetch pinned lastdb commit {sha}: {fetch.stderr.strip()}")
        shown = git_run(repo, "show", f"{sha}:{SNAPSHOT}")
        if shown.returncode != 0:
            raise SystemExit(f"pinned commit {sha} has no {SNAPSHOT}")
        deployed_doc = _load(shown.stdout, f"{sha}:{SNAPSHOT}")
        origin = f"LastDB Cloud {DEPLOYED_SOURCE_REF}@{source_sha} (fold @{sha})"

    errors, notices = compare(deployed_doc, head_doc)
    for notice in notices:
        print(f"note: {notice}")
    if errors:
        print(f"The Cloud API of this commit does not work against the deployed source\n{origin}.\n")
        for error in errors:
            print(f"- {error}")
        print(f"\n{FIX}")
        sys.exit(1)
    print(
        f"cloud-protocol-pin: requests and 2xx replies of {len(_operations(head_doc))} deployed-cloud routes "
        f"match {origin}."
    )


if __name__ == "__main__":
    main()
