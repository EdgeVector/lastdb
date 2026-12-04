#!/usr/bin/env python3
"""Check the public signed stable list for a due rollout, without AWS credentials."""

from __future__ import annotations

import argparse
import sys
from node_list_read import node_index, pinned_keys, read_verified
from node_list_rules import TARGETS, desired_rollout_percent, now_utc


def needs_advance(env: str) -> bool:
    """Return true only when a verified active stable entry can advance."""
    keys = pinned_keys(env)
    moment = now_utc()
    for target in TARGETS:
        found = read_verified(
            node_index(env), "stable", target, keys, missing_statuses=(404,)
        )
        if found is None:
            continue
        for entry in found[0]["releases"]:
            percent = entry["rollout"]["percent"]
            if desired_rollout_percent(entry, moment) > percent:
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
