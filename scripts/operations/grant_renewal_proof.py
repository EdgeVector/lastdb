#!/usr/bin/env python3
"""Grant renewal on real nodes: a short grant period, renewed by the owner's node.

A publisher and one member run as real `lastdbd` processes and sync through the
relay at --relay-url (CI: reference_relay on PRs and pushes to main, and the
LastDB Cloud DEV relay on daily runs). The grant period is short
(--period-ms, default 60 s), so the proof runs in minutes:

1. The publisher grants the member `write` for one period, with renew-until an
   hour ahead. The member holds the seed record.
2. Renewal: the owner's node renews the grant at least twice without a call. After
   the first grant end has passed, the member still receives a new record and its
   write is applied on its own stream, so the relay still serves it.
3. Role change: the publisher grants `read`. `write` stays in force until its end;
   from the next period the member holds `read` and its write is refused.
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
from urllib.parse import urlsplit

from shared_database_proof import SCHEMA, Member, converge, dump, wait
from record_runs import definition, require
import v1_records as v1

OUTCOMES = {}
MARGIN_S = 10


def now_ms():
    return int(time.time() * 1000)


def connect_dev(pub):
    """Enroll the publisher's fresh identity with the DEV cloud (`cloud connect --dev`), as People does.

    Loopback reference relays need no cloud credentials (`LASTDB_DEV_LOCAL_RELAY=1`).
    For a deployed relay, the node key signs a zero-PII registration and the home saves a
    per-device key. No shared account, API key or phrase is involved.
    """
    if urlsplit(pub.node.environment["LASTDB_RELAY_URL"]).hostname in ("127.0.0.1", "::1"):
        return
    pub.node.stop()
    result = subprocess.run(
        # repo-layer-check-ok: CI uses a loopback relay and returns above before this developer-only path.
        [str(pub.cli), "--data-dir", str(pub.node.home), "cloud", "connect", "--dev", "--json"],
        capture_output=True, text=True, timeout=90, check=False,
        env={**os.environ, **pub.node.daemon_env()})
    require(result.returncode == 0, f"cloud connect --dev exited {result.returncode}: {result.stderr[-400:]}")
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
    return next((row for row in rows if row.get("signer") == key), None)


def write(pub, key, note):
    item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=pub.db)
    status, reply = pub.post("/app/write", v1.contract.write_request([item]))
    require(status == 200, f"{key} write: HTTP {status} {reply!r}")


def write_answer(member, key):
    """What the plain write call answers the member for a create of `key`."""
    return member.write("create", key, {"id": key, "note": key}, {"type": "absent"}, str(uuid.uuid4()))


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
        time.sleep(0.5)
    require(len(ends) >= 3, f"fewer than two renewals in {3 * period_s + MARGIN_S}s: ends {ends}")
    return ends


def prove(pub, member, period_ms):
    period_s = period_ms / 1000
    pub.db = pub.act(action="create", name="renewal")["database"]["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Grant renewal proof ")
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
    time.sleep(max(0.0, granted["until_ms"] / 1000 + 0.5 - time.time()))
    write(pub, "after-renewal", "renewed")
    converge((member,), "after-renewal", "renewed", pub.key, pub.key)
    # write = direct on the member's own stream (Tom, 2026-12-03, lastdb #2186).
    mid = str(uuid.uuid4())
    status, reply = member.write("create", "m1", {"id": "m1", "note": "m1"}, {"type": "absent"}, mid)
    require(status == 200 and reply.get("status") == "applied" and reply.get("written") == 1,
            f"member write create m1: HTTP {status} {reply!r}")
    converge((pub, member), "m1", "m1", member.key, member.key)
    OUTCOMES["renewal_ends"] = ends
    print(f"2. renewed {len(ends) - 1} times; after the first grant end the member still reads and writes",
          flush=True)

    # Wait for enough headroom before write_end (and outside the half-period renewal window)
    # so the write grant neither expires nor auto-renews across the read grant call.
    min_remaining_ms = period_ms * 2 // 3
    row = wait(
        "a fresh write grant period before role change",
        lambda: (lambda g: g if g and g.get("role") == "write"
                 and g["until_ms"] - now_ms() >= min_remaining_ms else None)(member_grant(pub, member.key)),
        seconds=period_s + MARGIN_S,
    )
    write_end = row["until_ms"]
    changed = now_ms()
    pub.act(action="grant", database=pub.db, grantee=member.key, role="read",
            period_ms=period_ms, renew_until_ms=now_ms() + 3_600_000)
    require(member_grant(pub, member.key)["role"] == "write", "a role change applied before the next period")
    wait("the read role from the next period",
         lambda: (member_grant(pub, member.key) or {}).get("role") == "read",
         seconds=period_s + MARGIN_S)
    require(now_ms() >= write_end, "read replaced write before the write grant ended")
    status, reply = wait("the member's write to be refused",
                         lambda: (lambda r: r if r[0] == 403 else None)(write_answer(member, "m2")),
                         seconds=MARGIN_S * 2)
    OUTCOMES["role_change_ms"] = now_ms() - changed
    print(f"3. role change to read applied after the write grant ended; the member's write refused {status}", flush=True)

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
    nodes = [Member(name, args, args.output) for name in ("owner", "member")]
    proposals, failure = {}, None
    try:
        for node in nodes:
            node.start()
        prove(*nodes, args.period_ms)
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
