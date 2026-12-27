#!/usr/bin/env python3
"""Live DEV Direct Sync proof for EdgeVector/lastdb-infra.

Builds with `--features direct-r2-dev` auto-enable Direct Sync on fresh enrolled
DEV homes. This script drives real `lastdbd` / `lastdb` against the live DEV
frame relay and R2 read origin and records each sub-proof in summary.json.

Never logs recovery phrases, share-link tokens, presigned URLs, or secrets.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]

from direct_sync_dev_journeys import (  # noqa: E402
    prove_attachment, prove_fresh_restore, prove_multi_db_owned, prove_public_any_read,
    prove_shared_member,
)
from direct_sync_dev_nodes import DirectHome, dump  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-url", required=True,
                        help="DEV admission / attachment origin (never a relay override on owner homes)")
    parser.add_argument("--read-origin", required=True,
                        help="HTTPS direct_r2_read_origin (default DEV: https://sync-dev.lastdb.com)")
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--version-marker", help="expected /api/version marker of a published binary")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    args.relay_url = args.relay_url.rstrip("/")
    args.read_origin = args.read_origin.rstrip("/")
    os.environ["LASTDB_DIRECT_R2_READ_ORIGIN"] = args.read_origin
    os.environ.setdefault("LASTDB_ENV", "dev")

    journeys, failure, cleanup_failure = {}, None, None
    members = []
    owner = DirectHome("owner", args, args.output)
    members.append(owner)
    try:
        owner.init_home()
        owner.enroll()
        owner.start()
        multi, databases = prove_multi_db_owned(owner)
        journeys["multi_db_owned"] = multi
        shared_db = databases[0]

        restore_outcome, restored = prove_fresh_restore(args, args.output, owner, databases)
        members.append(restored)
        journeys["fresh_device_restore"] = restore_outcome

        shared_outcome, member, share_link = prove_shared_member(
            args, args.output, owner, shared_db)
        members.append(member)
        journeys["shared_member"] = shared_outcome

        public_outcome, reader = prove_public_any_read(
            args, args.output, owner, shared_db, share_link)
        members.append(reader)
        journeys["public_any_read"] = public_outcome

        journeys["attachment"] = prove_attachment(
            owner, (restored, member, reader), shared_db)
    except Exception as error:  # noqa: BLE001 bounded evidence, then fail closed
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(members)
    finally:
        for member in members:
            try:
                member.node.close()
            except Exception as error:  # noqa: BLE001
                cleanup_failure = cleanup_failure or error
                print(f"{member.name}: owned node cleanup failed: {error}", file=sys.stderr)

    relay_label = "configured DEV relay"
    if args.relay_url.startswith(("http://127.0.0.1", "http://[::1]")):
        relay_label = args.relay_url
    result = {
        "source_revision": args.revision,
        "relay": relay_label,
        "read_origin": "configured",
        "direct_r2": {
            "feature": "direct-r2-dev",
            "auto_enable_fresh_dev_homes": True,
        },
        "journeys": journeys,
    }
    if failure is not None:
        result["failure"] = str(failure)
    if cleanup_failure is not None:
        result["cleanup_failure"] = str(cleanup_failure)
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    if failure is not None or cleanup_failure is not None:
        raise SystemExit(1)
    print("Direct Sync DEV proof passed", flush=True)


if __name__ == "__main__":
    main()
