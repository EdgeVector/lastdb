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
   from the next period the member holds `read` and its write is refused. A stopped
   reader then restarts after the owner snapshots and follows the new prefix.
4. Removing members: remove_member sets renew-until to now. Renewal stops, each
   member leaves the grants within one period. The owner's node then snapshots on
   its own so the database moves to a new place the relay does not name to that
   member. A later cutoff of another member still schedules its own snapshot, even if
   the owner is stopped across that later grant end.
5. Access that runs out: nobody removes the reader, and the owner's node cannot write down
   that it looked at the relay. The database still moves once, and only once.
6. Two owner devices: the second one moves the database just before a grant ends, while the
   reader may still follow. The first one comes back after the end and moves it again.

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


def prove(pub, member, other, period_ms):
    period_s = period_ms / 1000
    pub.create_database("renewal", "Grant renewal proof ")
    pub.put("seed", "seed")
    member.join(pub)
    other.join(pub)
    granted = pub.act(action="grant", database=pub.db, grantee=member.key, role="write",
                      period_ms=period_ms, renew_until_ms=now_ms() + 3_600_000)
    require(granted.get("period_ms") == period_ms and "renew_until_ms" in granted, f"grant reply {granted!r}")
    wait("member to hold the seed record", lambda: member.row("seed"))
    print(f"1. write granted for {period_s:.0f}s with renew-until an hour ahead; the member holds the seed",
          flush=True)

    first_place = pub.place(pub.db)
    ends = renewals(pub, member, granted["until_ms"], period_s)
    require(pub.place(pub.db) == first_place, "a renewed grant moved the database")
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
    prove_removals(pub, member, other, period_ms)


def prove_removals(pub, member, other, period_ms):
    period_s = period_ms / 1000
    later = period_ms * 3
    pub.act(action="grant", database=pub.db, grantee=other.key, role="read",
            period_ms=later, renew_until_ms=now_ms() + 3_600_000)
    wait("the later member to hold the seed", lambda: other.row("seed"))
    before = pub.place(pub.db)
    removed = pub.act(action="remove_member", database=pub.db, grantee=member.key)
    other_removed = pub.act(action="remove_member", database=pub.db, grantee=other.key)
    end, other_end = removed["until_ms"], other_removed["until_ms"]
    require(removed.get("renew_until_ms", end + 1) <= now_ms(), f"remove_member reply {removed!r}")
    require(end <= now_ms() + period_ms, f"access after removal ends past one period: {removed!r}")
    require(other_end > end, f"the later member did not keep a later grant end: {other_removed!r}")
    wait("the member to leave the grants", lambda: member_grant(pub, member.key) is None,
         seconds=period_s + MARGIN_S)
    wait("automatic cutoff snapshot after the grant ended",
         lambda: pub.place(pub.db) not in (None, before),
         seconds=period_s + MARGIN_S * 3)
    pub.put("after-removal", "removed")
    wait("the relay to hold the record", lambda: uploaded(pub.node, pub.db))
    wait("the later member follows the first cutoff", lambda: other.row("after-removal"))
    after_first = pub.place(pub.db)
    require(now_ms() < other_end, "the later grant ended before the owner could be stopped")
    pub.stop()

    def still_cut_off():
        member.wake()
        require(member.row("after-removal") is None,
                "a record written after the move reached the removed member")
        return member.place(member.db) != after_first

    wait("removed member stays off the new place", still_cut_off, seconds=MARGIN_S * 2)
    member.stop()
    member.start()

    wait("removed member stays off the new place after a restart", still_cut_off, seconds=MARGIN_S * 2)
    wait("the later grant to end while the owner is stopped",
         lambda: now_ms() >= other_end,
         seconds=(later / 1000) + MARGIN_S)
    pub.start()
    wait("automatic cutoff snapshot after the later grant ended",
         lambda: pub.place(pub.db) not in (None, after_first),
         seconds=(later / 1000) + MARGIN_S * 3)
    pub.put("after-later-removal", "later")
    wait("the relay to hold the later record", lambda: uploaded(pub.node, pub.db))

    def later_cut_off():
        other.wake()
        require(other.row("after-later-removal") is None,
                "a record written after the later move reached the later member")
        return other.place(other.db) != pub.place(pub.db)

    wait("later removed member stays off the newest place", later_cut_off, seconds=MARGIN_S * 2)
    OUTCOMES["removed_end_ms"] = end
    OUTCOMES["later_removed_end_ms"] = other_end
    print("4. after remove_member the owner snapshotted on its own for each grant end; "
          "neither removed member received the records written after their cutoff, also after a restart",
          flush=True)


def snapshot(node, database):
    """Snapshot `database` from this node and wait until the snapshot is complete."""
    nonce = node.node.call("/api/v2/backup/snapshot", {"database": database})[0]["nonce"]

    def ready():
        state = node.node.call(f"/api/v2/backup/snapshot?database={database}&nonce={nonce}")[0]
        require(not state.get("error"), f"{node.name}: the snapshot failed: {state!r}")
        return state.get("ready")

    wait(f"{node.name} to complete a snapshot", ready)


def settled(nodes, database, past, seconds=8):
    """Wait until every node is at one place other than `past` and stays there. Returns that place."""
    since = {"place": None, "at": 0.0}

    def still():
        places = {node.place(database) for node in nodes}
        place = places.pop() if len(places) == 1 else None
        if place in (None, past) or place != since["place"]:
            since.update(place=place, at=time.monotonic())
            return None
        return place if time.monotonic() - since["at"] >= seconds else None

    return wait("the database to stay at one place", still)


def kept_out(pub, reader, key):
    """A record written now reaches the relay and never the reader."""
    pub.put(key, key)
    wait(f"the relay to hold {key}", lambda: uploaded(pub.node, pub.db))
    until = time.monotonic() + MARGIN_S
    while time.monotonic() < until:
        reader.wake()
        require(reader.row(key) is None, f"{key} reached a reader whose access had ended")
        time.sleep(0.5)
    require(reader.place(pub.db) != pub.place(pub.db), "a reader whose access had ended knows the new place")


def let_in(pub, reader, period_ms):
    """A read grant that nobody renews. Returns its end."""
    granted = pub.act(action="grant", database=pub.db, grantee=reader.key, role="read", period_ms=period_ms)
    require("renew_until_ms" not in granted, f"the grant would be renewed: {granted!r}")
    wait(f"{reader.name} to hold the seed", lambda: reader.row("seed"))
    return granted["until_ms"]


def prove_running_out(pub, guest, period_ms):
    # Without its note a restarted node leaves an unfinished snapshot to others for a while.
    snapshot(pub, pub.db)
    past = pub.place(pub.db)
    pub.stop()
    # A folder where the file goes: every write of it fails.
    kept = pub.node.home / "log-sync" / pub.db / "access-end.json"
    kept.unlink(missing_ok=True)
    kept.mkdir()
    pub.start()
    guest.join(pub)
    # Without its note the node moves the database once more for the ends before.
    settled((pub,), pub.db, past)
    end = let_in(pub, guest, period_ms * 2)
    before = pub.place(pub.db)
    wait("the guest to reach the present place", lambda: guest.place(pub.db) == before)
    require(now_ms() < end, "the grant ended before the guest was in")
    wait("the move after access ran out", lambda: pub.place(pub.db) != before,
         seconds=period_ms / 500 + MARGIN_S * 3)
    require(now_ms() >= end, "the database moved before access ran out")
    moved = pub.place(pub.db)
    kept_out(pub, guest, "after-running-out")
    require(settled((pub,), pub.db, before) == moved, "one access end moved the database more than once")
    pub.stop()
    kept.rmdir()
    pub.start()
    settled((pub,), pub.db, moved)
    print("5. access that ran out moved the database once, with no note kept on disk", flush=True)


def prove_second_device(pub, second, guest, phrase, period_ms):
    past = pub.place(pub.db)
    second.restore(phrase)
    second.db = pub.db
    second.start()
    guest.join(pub)
    settled((pub, second), pub.db, past)
    end = let_in(pub, guest, period_ms * 4)
    wait("the second device to hold the grant", lambda: member_grant(second, guest.key))
    pub.stop()
    before = second.place(pub.db)
    snapshot(second, pub.db)
    early = second.place(pub.db)
    require(early != before, "the second device did not move the database")
    wait("the guest to follow the early move", lambda: guest.place(pub.db) == early)
    second.stop()
    require(now_ms() < end, "the grant ended before the early move was done")
    time.sleep(max(0.0, end / 1000 + 1 - time.time()))
    pub.start()
    wait("a move after the end, past the early one", lambda: pub.place(pub.db) not in (before, early))
    kept_out(pub, guest, "after-early-move")
    second.start()
    place = settled((pub, second), pub.db, early)
    OUTCOMES["place_after_both_devices"] = place
    print("6. a move that another owner device made before the end did not count as the cutoff", flush=True)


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
    nodes = [Member(name, args, args.output, relay) for name in ("owner", "member", "other", "guest", "visitor", "second")]
    pub, member, other, guest, visitor, second = nodes
    failure = None
    try:
        relay.start()
        phrase = pub.init()
        for node in nodes[:-1]:
            node.start()
        prove(pub, member, other, args.period_ms)
        prove_running_out(pub, guest, args.period_ms)
        prove_second_device(pub, second, visitor, phrase, args.period_ms)
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump([node for node in nodes if node.node.process is not None])
    finally:
        cleanup_owned(nodes, [relay])
    if failure is not None:
        raise SystemExit(1)
    (args.output / "summary.json").write_text(json.dumps(OUTCOMES, indent=2))
    print("Grant renewal proof passed", flush=True)


if __name__ == "__main__":
    main()
