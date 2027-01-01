#!/usr/bin/env python3
"""Grant renewal on real nodes: a short grant period, renewed by the owner's node.

A publisher and one member run as real `lastdbd` processes and sync through a
local relay. The grant period is short (--period-ms, default 60 s), so the
proof runs in minutes:

1. The publisher grants the member `write` for one period, with renew-until an
   hour ahead. The member holds the seed record.
2. Renewal: the owner's node renews the grant at least twice without a call. After
   the first grant end has passed, the member still receives a new record and its
   write is applied on its own stream, so the relay still serves it.
3. Role change: the publisher grants `read`. `write` stays in force until its end;
   from the next period the member holds `read` and its write is refused. The reader then
   stops while a snapshot moves the database, and catches up at the new place when it starts.
4. Removing a member: remove_member sets renew-until to now. Renewal stops, the
   member leaves the grants within one period. The next snapshot moves the
   database to a new place that the relay does not name to the member, so a
   record written after it does not reach the member.

A failure prints each node's sync status and log warnings.
"""
import argparse
import json
import sys
import time
from pathlib import Path

from member_node import Member, converge, dump, uploaded
from personal_proof_cleanup import cleanup_owned
from personal_proof_nodes import Relay, wait
from record_runs import require

OUTCOMES = {}
MARGIN_S = 10


def now_ms():
    return int(time.time() * 1000)


def member_grant(pub, key):
    """The member's row in the publisher's folded grants, or None."""
    rows = pub.act(action="grants", database=pub.db).get("members") or []
    return next((row for row in rows if row.get("signer") == key), None)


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
        # An idle node looks at its databases every ten minutes at most, longer than this short period.
        pub.wake()
        time.sleep(0.5)
    require(len(ends) >= 3, f"fewer than two renewals in {3 * period_s + MARGIN_S}s: ends {ends}")
    return ends


def reader_restarts(pub, member):
    """A read-only member that was stopped during a move of the database finds the new place."""
    before = pub.place(pub.db)
    member.stop()
    pub.node.call("/api/v2/backup/snapshot", {"database": pub.db})
    wait("the database to move while the reader is stopped", lambda: pub.place(pub.db) not in (None, before))
    pub.put("while-stopped", "missed")
    wait("the relay to hold the record", lambda: uploaded(pub.node, pub.db))
    member.start()
    converge((member,), "while-stopped", "missed", pub.key)
    wait("the reader to reach the new place", lambda: member.place(member.db) == pub.place(pub.db))
    print("3b. a reader that was stopped during a move started again and caught up at the new place", flush=True)


def prove(pub, member, period_ms):
    period_s = period_ms / 1000
    pub.create_database("renewal", "Grant renewal proof ")
    pub.put("seed", "seed")
    member.join(pub)
    granted = pub.act(action="grant", database=pub.db, grantee=member.key, role="write",
                      period_ms=period_ms, renew_until_ms=now_ms() + 3_600_000)
    require(granted.get("period_ms") == period_ms and "renew_until_ms" in granted, f"grant reply {granted!r}")
    wait("member to hold the seed record", lambda: member.row("seed"))
    print(f"1. write granted for {period_s:.0f}s with renew-until an hour ahead; the member holds the seed",
          flush=True)

    ends = renewals(pub, member, granted["until_ms"], period_s)
    time.sleep(max(0.0, granted["until_ms"] / 1000 + 0.5 - time.time()))
    pub.put("after-renewal", "renewed")
    converge((member,), "after-renewal", "renewed", pub.key)
    member.put("m1", "m1")
    converge((pub, member), "m1", "m1", member.key)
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
    status, _reply = wait("the member's write to be refused",
                         lambda: (lambda r: r if r[0] == 403 else None)(member.send("m2", "m2")),
                         seconds=MARGIN_S * 2)
    OUTCOMES["role_change_ms"] = now_ms() - changed
    print(f"3. role change to read applied after the write grant ended; the member's write refused {status}", flush=True)

    reader_restarts(pub, member)

    removed = pub.act(action="remove_member", database=pub.db, grantee=member.key)
    end = removed["until_ms"]
    require(removed.get("renew_until_ms", end + 1) <= now_ms(), f"remove_member reply {removed!r}")
    require(end <= now_ms() + period_ms, f"access after removal ends past one period: {removed!r}")
    wait("the member to leave the grants", lambda: member_grant(pub, member.key) is None,
         seconds=period_s + MARGIN_S)
    before = pub.place(pub.db)
    pub.node.call("/api/v2/backup/snapshot", {"database": pub.db})
    wait("the snapshot in a new place", lambda: pub.place(pub.db) not in (None, before))
    pub.put("after-removal", "removed")
    wait("the relay to hold the record", lambda: uploaded(pub.node, pub.db))
    for _ in range(MARGIN_S):
        member.wake()
        time.sleep(1)
    require(member.row("after-removal") is None, "a record written after the move reached the removed member")
    OUTCOMES["removed_end_ms"] = end
    print("4. after remove_member the member left the grants within one period; after the next snapshot it receives nothing",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--period-ms", type=int, default=60_000)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    relay = Relay(Path(args.relay_bin), args.output)
    nodes = [Member(name, args, args.output, relay) for name in ("owner", "member")]
    failure = None
    try:
        relay.start()
        for node in nodes:
            node.start()
        prove(*nodes, args.period_ms)
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(nodes)
    finally:
        cleanup_owned(nodes, [relay])
    if failure is not None:
        raise SystemExit(1)
    (args.output / "summary.json").write_text(json.dumps(OUTCOMES, indent=2))
    print("Grant renewal proof passed", flush=True)


if __name__ == "__main__":
    main()
