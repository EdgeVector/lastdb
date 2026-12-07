#!/usr/bin/env python3
"""Refuse a breaking change to the relay contract.

contracts/snapshots/lastdb-cloud-relay.openapi.json is generated from the relay_protocol crate (the
`contracts` job checks that first via `scripts/ci/check_contracts.py`). This compares the base
commit's file with the generated one using a pinned oasdiff (fail-closed on tool/parse errors)
and fails on any change it rates WARN or ERR: within protocol 1 a change may only add. The label
`relay-contract-break-approved` lets a reviewed break through, for example removing /relay/v1/
once /relay/v2/ serves every client.

Every wire-semantic change to the generated contract must also raise its revision (info.version,
`<protocol>.<revision>`, from relay_protocol::REVISION): doc-comment-only edits (`description`,
`title`, `summary`) do not force a wire revision bump.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

from contracts_lib import ensure_base_commit, git_show_base, run_oasdiff_breaking, strip_doc_keys
from openapi_extra_checks import diff_relay_extensions, diff_unreferenced_schemas

CONTRACT = "contracts/snapshots/lastdb-cloud-relay.openapi.json"
GENERATED_MARK = "Generated from the relay_protocol crate"


def revision_of(document: dict) -> tuple[str, int] | None:
    """(protocol, revision) of info.version: `1.4` is ("1", 4), `1` is ("1", 0)."""
    version = str(document.get("info", {}).get("version", ""))
    protocol, _, revision = version.partition(".")
    if not protocol.isdigit() or (revision and not revision.isdigit()):
        return None
    return protocol, int(revision or 0)


def check_revision(base_text: str, head_text: str) -> str | None:
    """None when the revision rule holds, else the error."""
    base, head = json.loads(base_text), json.loads(head_text)
    if strip_doc_keys(base) == strip_doc_keys(head):
        return None
    base_rev, head_rev = revision_of(base), revision_of(head)
    if head_rev is None:
        return f"the generated contract has no revision: info.version {head.get('info', {}).get('version')!r}"
    if base_rev is None or base_rev[0] != head_rev[0]:
        return None  # another protocol: the breaking check below decides
    if head_rev[1] <= base_rev[1]:
        return (
            f"the contract changed semantically but its revision did not rise "
            f"(base {base_rev[0]}.{base_rev[1]}, head {head_rev[0]}.{head_rev[1]}): "
            f"raise relay_protocol::REVISION by one"
        )
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", required=True, help="base commit to compare against")
    parser.add_argument("--head-file", required=True, type=Path, help="generated contract")
    parser.add_argument("--oasdiff", required=True, help="path to the pinned oasdiff binary")
    parser.add_argument("--break-approved", action="store_true",
                        help="the pull request carries relay-contract-break-approved")
    args = parser.parse_args()

    if not args.head_file.is_file():
        print(f"::error::relay contract: missing generated file {args.head_file}")
        return 1
    head_text = args.head_file.read_text(encoding="utf-8")
    if GENERATED_MARK not in head_text:
        print(f"::error::relay contract: generated file is missing crate marker ({GENERATED_MARK!r})")
        return 1

    try:
        has_base = ensure_base_commit(args.base)
    except RuntimeError as exc:
        print(f"::error::relay contract: {exc}")
        return 1
    if not has_base:
        print("relay contract: no base commit; nothing to compare")
        return 0

    text = git_show_base(args.base, CONTRACT)
    if text is None:
        print(f"relay contract: {args.base} has no {CONTRACT}; nothing to compare")
        return 0
    if GENERATED_MARK not in text:
        print(
            f"relay contract: the base file at {args.base} was written by hand; "
            "this change makes it generated, so there is no generated contract to compare"
        )
        return 0

    revision_error = check_revision(text, head_text)
    if revision_error:
        print(f"::error::relay contract: {revision_error}")
        return 1
    print("relay contract: the revision rule holds")

    with tempfile.TemporaryDirectory() as scratch:
        base_path = Path(scratch) / "base.json"
        base_path.write_text(text, encoding="utf-8")
        tool_ok, flagged, report = run_oasdiff_breaking(args.oasdiff, base_path, args.head_file)

    if report:
        print(report)
    if not tool_ok:
        print(f"::error::relay contract: {report}")
        return 1

    base_doc, head_doc = json.loads(text), json.loads(head_text)
    schema_breaking, _ = diff_unreferenced_schemas(base_doc, head_doc, rollback_safe=False)
    ext_breaking, _ = diff_relay_extensions(base_doc, head_doc)
    extra_breaking = schema_breaking + ext_breaking
    for item in extra_breaking:
        print(f"error [contract-extra]: {item}")

    if not flagged and not extra_breaking:
        print("relay contract: additions only")
        return 0
    if args.break_approved:
        print("relay contract: breaking change approved by label relay-contract-break-approved")
        return 0
    print(
        "::error::The relay contract changed in a way that breaks protocol 1 clients. Only "
        "additions are allowed under /relay/v1/. A breaking change is protocol 2 "
        "(/relay/v2/); removing v1 needs the label relay-contract-break-approved."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
