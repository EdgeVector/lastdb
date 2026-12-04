#!/usr/bin/env python3
"""Check the public signed stable list for a due rollout, without AWS credentials."""

from __future__ import annotations

import argparse
import sys
from datetime import timedelta

from node_list_read import node_index, pinned_keys, read_verified
from node_list_rules import TARGETS, now_utc, parse_time


def needs_advance(env: str) -> bool:
    """Return true only when a verified active stable entry can advance."""
    keys = pinned_keys(env)
    found = read_verified(node_index(env), "stable", TARGETS[0], keys)
    if found is None:
        return False
    doc = found[0]
    moment = now_utc()
    for entry in doc["releases"]:
        percent = entry["rollout"]["percent"]
        if entry["status"] != "active" or percent >= 100:
            continue
        age = moment - parse_time(entry["rollout"]["started_at"])
        wanted = 100 if age >= timedelta(hours=48) else 50 if age >= timedelta(hours=24) else percent
        if wanted > percent:
            return True
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", choices=("prod", "dev"), required=True)
    args = parser.parse_args()
    # Fail closed on any fetch, signature, or schema error. A skipped rollout
    # is safe only when the public signed list was read and verified.
    print("true" if needs_advance(args.env) else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main())
