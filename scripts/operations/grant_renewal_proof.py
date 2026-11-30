#!/usr/bin/env python3
"""Grant renewal on real nodes: a short grant period, renewed by the owner's node.

A publisher and one member run as real `lastdbd` processes and sync through the
relay at --relay-url (CI: the Exemem DEV relay). The grant period is short
(--period-ms, default 60 s), so the proof runs in minutes:

1. The publisher grants the member `write` for one period, with renew-until an
   hour ahead. The member holds the seed record.
2. Renewal: the owner's node renews the grant at least twice without a call. After
   the first grant end has passed, the member still receives a new record and its
   proposal is published, so the relay still serves it.
3. Role change: the publisher grants `read`. `write` stays in force until its end;
   from the next period the member holds `read` and cannot submit.
4. Removing a member: remove_member sets renew-until to now. Renewal stops, the
   member leaves the grants within one period, and a record written after its
   grant end does not reach it.

A failure prints the proposal statuses and each node's log warnings.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from shared_database_proof import SCHEMA, Member, converge, dump, settle, wait
from record_runs import definition, require
import v1_records as v1

OUTCOMES = {}
MARGIN_S = 15


def now_ms():
    return int(time.time() * 1000)


def connect_dev(pub):
    """Enroll the publisher's fresh identity with the DEV cloud (`backup connect --dev`), as People does.

    The node key signs a zero-PII registration and the home saves a per-device key. No shared
    account, API key or phrase is involved. The grant and link routes need saved credentials.
    """
    pub.node.stop()
    result = subprocess.run(
        [str(pub.cli), "--data-dir", str(pub.node.home), "backup", "connect", "--dev", "--json"],
        capture_output=True, text=True, timeout=90, check=False,
        env={**os.environ, **pub.node.daemon_env()})
    require(result.returncode == 0, f"backup connect --dev exited {result.returncode}: {result.stderr[-400:]}")
    pub.node.start()


def sync_status(nodes):
    """Each node's cloud sync status, for a failure."""
    for node in nodes:
        try:
            status = node.node.call("/api/status")[0].get("status", {})
            print(f"{node.name} cloud_sync: {json.dumps(status.get('cloud_sync'))[:3000]}", file=sys.stderr)
        except Exception as error:  # noqa: BLE001 diagnostics only
            print(f"{node.name} status unavailable: {error}", file=sys.stderr)


def member_grant(pub, key):
    """The member's row in the publisher's folded grants, or None."""
    rows = pub.act(action="grants", database=pub.db).get("members") or []
    return next((row for row in rows if row.get("nodeKey") == key), None)


def write(pub, key, note):
    item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=pub.db)
    status, reply = pub.post("/v1/write", {"mutations": [item]})
    require(status == 200, f"{key} write: HTTP {status} {reply!r}")


def submit_status(member, key):
    status, reply = member.post("/v1/x/databases", {
        "action": "submit", "database": member.db, "idempotency_key": str(uuid.uuid4()),
        "mutation": {"type": "mutation", "schema": SCHEMA, "key_value": {"hash": key},
                     "mutation_type": "create", "expected": {"type": "absent"},
                     "record": {"id": key, "note": key}}})
    return status, reply


def renewals(pub, member, first_end, period_s):
    """Watch the grant end move forward twice, each time before the previous end."""
    ends, deadline = [first_end], time.monotonic() + 3 * period_s + MARGIN_S
    while len(ends) < 3 and time.monotonic() < deadline:
        row = member_grant(pub, member.key)
        require(row is not None and row.get("role") == "write",
                f"the member lost its write grant before two renewals: {row!r} ends {ends}")
        end = row["until_ms"]
        if end > ends[-1]:
            require(now_ms() < ends[-1], f"renewal came after the grant end {ends[-1]}: {end}")
            ends.append(end)
        time.sleep(1)
    require(len(ends) >= 3, f"fewer than two renewals in {3 * period_s + MARGIN_S}s: ends {ends}")
    return ends


def prove(pub, member, proposals, period_ms):
    period_s = period_ms / 1000
    pub.db = pub.act(action="create", name="renewal", sharingMode="whole_database")["database"]["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Grant renewal proof ")
    schema.pop("source", None)
    pub.act(action="declare_schema", database=pub.db, schema=schema)
    write(pub, "seed", "seed")
    connect_dev(pub)
    link = pub.act(action="share_link", database=pub.db)["link"]
    member.db = pub.db
    member.act(action="accept", link=link)
    granted = pub.act(action="grant", database=pub.db, grantee=member.key, role="write",
                      period_ms=period_ms, renew_until_ms=now_ms() + 3_600_000)
    require(granted.get("period_ms") == period_ms and "renew_until_ms" in granted, f"grant reply {granted!r}")
    wait("member to hold the seed record", lambda: member.row("seed"))
    print(f"1. write granted for {period_s:.0f}s with renew-until an hour ahead; the member holds the seed",
          flush=True)

    ends = renewals(pub, member, granted["until_ms"], period_s)
    time.sleep(max(0.0, granted["until_ms"] / 1000 + 2 - time.time()))
    write(pub, "after-renewal", "renewed")
    converge((member,), "after-renewal", "renewed", pub.key, pub.key)
    proposals["after-renewal"] = (member, member.propose("create", "m1", {"id": "m1", "note": "m1"},
                                                         {"type": "absent"}))
    settle({"after-renewal": proposals["after-renewal"]}, {"after-renewal": "published"})
    OUTCOMES["renewal_ends"] = ends
    print(f"2. renewed {len(ends) - 1} times; after the first grant end the member still reads and proposes",
          flush=True)

    write_end = member_grant(pub, member.key)["until_ms"]
    changed = now_ms()
    pub.act(action="grant", database=pub.db, grantee=member.key, role="read",
            period_ms=period_ms, renew_until_ms=now_ms() + 3_600_000)
    require(member_grant(pub, member.key)["role"] == "write", "a role change applied before the next period")
    wait("the read role from the next period",
         lambda: (member_grant(pub, member.key) or {}).get("role") == "read",
         seconds=period_s + MARGIN_S)
    require(now_ms() >= write_end, "read replaced write before the write grant ended")
    status, reply = wait("the member's submit to be refused",
                         lambda: (lambda r: r if r[0] == 403 else None)(submit_status(member, "m2")),
                         seconds=MARGIN_S * 2)
    OUTCOMES["role_change_ms"] = now_ms() - changed
    print(f"3. role change to read applied after the write grant ended; submit refused {status}", flush=True)

    removed = pub.act(action="remove_member", database=pub.db, grantee=member.key)
    end = removed["until_ms"]
    require(removed.get("renew_until_ms", end + 1) <= now_ms(), f"remove_member reply {removed!r}")
    require(end <= now_ms() + period_ms, f"access after removal ends past one period: {removed!r}")
    wait("the member to leave the grants", lambda: member_grant(pub, member.key) is None,
         seconds=period_s + MARGIN_S)
    write(pub, "after-removal", "removed")
    time.sleep(MARGIN_S)
    require(member.row("after-removal") is None, "a record written after the grant end reached the member")
    OUTCOMES["removed_end_ms"] = end
    print("4. after remove_member the member left the grants within one period and stopped receiving",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-url", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--period-ms", type=int, default=60_000)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    nodes = [Member(name, args, args.output) for name in ("publisher", "member")]
    proposals, failure = {}, None
    try:
        for node in nodes:
            node.start()
        prove(*nodes, proposals, args.period_ms)
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(nodes, proposals)
        sync_status(nodes)
    finally:
        for node in nodes:
            try:
                node.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{node.name}: cleanup failed: {error}", file=sys.stderr)
    if failure is not None:
        raise SystemExit(1)
    (args.output / "summary.json").write_text(json.dumps(OUTCOMES, indent=2))
    print("Grant renewal proof passed", flush=True)


if __name__ == "__main__":
    main()
