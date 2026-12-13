"""A protocol refusal holds one database while the other uploads, then a compatible start drains it.
An entry of a kind the node does not know holds its database the same way."""
import time

from harness import poll_until
from personal_proof_gate import Gate
from record_runs import held, require
from shared_proof_reads import write
from shared_proof_relay import stream_head
from shared_proof_status import status
from shared_proof_table import status_of


def spool(owner, database):
    row = next(row for row in status(owner)["databases"]["all"] if row["id"] == database)
    return row["spool_acked"], row["spool_head"]


def healthy_writes(owner, database):
    # Start each write only after its predecessor is acknowledged. At least one pair must
    # cross the local relay within one normal poll interval, even if a busy runner delays another.
    elapsed = []
    for attempt in range(3):
        start = time.monotonic()
        for item in range(2):
            write(owner, f"while-peer-needs-upgrade-{attempt}-{item}", (database,))
            target = spool(owner, database)[1]
            poll_until(30, lambda: spool(owner, database)[0] >= target,
                       timeout_error="the healthy write was not acknowledged")
        elapsed.append(time.monotonic() - start)
        if elapsed[-1] < 2:
            return elapsed
    raise RuntimeError(f"healthy writes waited for the two-second poll: pair times {elapsed!r}")


def prove_upgrade_hold(owner, peer, healthy, relay, wait):
    blocked = owner.db
    gate = Gate(relay.url)
    old_url = owner.node.environment["LASTDB_RELAY_URL"]
    owner.node.stop()
    owner.node.environment["LASTDB_RELAY_URL"] = gate.url
    try:
        owner.node.start()
        wait("both spools to drain before the refusal",
             lambda: all(a == h for a, h in (spool(owner, db) for db in (blocked, healthy))))
        gate.upgrade_database = blocked
        wait("the blocked database to report the protocol upgrade",
             lambda: "Upgrade LastDB" in (status(owner)["cloud_sync"]["databases"][blocked].get("last_turn_error") or ""))
        acked, _ = spool(owner, blocked)
        write(owner, "queued-before-upgrade", (blocked,))
        through = spool(owner, blocked)[1]
        require(through > acked, "the write did not reach the refused database's spool")
        _, shown = status_of(owner)
        require("Upgrade LastDB" in shown, "lastdb status did not show how to resume sync")

        before = stream_head(relay, owner, healthy)
        pair_times = healthy_writes(owner, healthy)
        wait("the healthy write on the relay", lambda: stream_head(relay, owner, healthy) > before)
        # Keep the hold through more than one normal two-second poll, including local wakes.
        time.sleep(3.0)
        require(gate.upgrade_refusals == 1, f"the node asked the refused database {gate.upgrade_refusals} times")
        require(spool(owner, blocked)[0] == acked and peer.row("queued-before-upgrade") is None,
                "the blocked entry was acknowledged or delivered before the compatible restart")
        owner.node.stop()
        gate.upgrade_database = None
        owner.node.start()  # Same home and URL, with a relay that now accepts the binary's protocol.
        wait("the original queue position to be acknowledged", lambda: spool(owner, blocked)[0] >= through)
        wait("the peer to receive the original write",
             lambda: held((peer.row("queued-before-upgrade") or {}).get("record") or {}).get("note") == "followed")
        require("Upgrade LastDB" not in status_of(owner)[1], "the upgrade refusal survived recovery")
        print("A protocol upgrade refusal held one database. The other uploaded, and the original write "
              "reached the peer after a compatible restart.", flush=True)
        return {"refusals": gate.upgrade_refusals, "queued_through": through, "healthy_pair_seconds": pair_times}
    finally:
        try:
            owner.node.stop()
        finally:
            owner.node.environment["LASTDB_RELAY_URL"] = old_url
            gate.server.shutdown()
            gate.server.server_close()
        owner.node.start()


def prove_newer_kind_hold(owner, peer, relay, wait):
    """An entry of a kind this LastDB does not know: the node applies nothing of it, holds the database,
    and says that the database needs a newer LastDB. A start against a relay that serves known kinds
    takes the same entry."""
    database = owner.db
    gate = Gate(relay.url)
    old_url = owner.node.environment["LASTDB_RELAY_URL"]
    owner.node.stop()
    owner.node.environment["LASTDB_RELAY_URL"] = gate.url
    try:
        owner.node.start()
        wait("the spool to drain before the newer entry", lambda: spool(owner, database)[0] == spool(owner, database)[1])
        gate.newer_kind_database = database
        write(peer, "from-a-newer-lastdb", (database,))

        def error():
            return status(owner)["cloud_sync"]["databases"][database].get("last_turn_error") or ""

        try:
            wait("the database to report that it needs a newer LastDB",
                 lambda: "Upgrade LastDB" in error() and "needs a newer LastDB" in error())
        except Exception as failure:
            raise RuntimeError(f"{failure}; last_turn_error {error()!r}, answers with the unknown kind "
                               f"{gate.newer_kind_answers}, the entry arrived: {owner.row('from-a-newer-lastdb') is not None}") from failure
        require("`tally`" in error(), f"the status does not name the kind: {error()!r}")
        _, shown = status_of(owner)
        require("needs a newer LastDB" in shown, "lastdb status did not say that the database needs a newer LastDB")
        asked = gate.newer_kind_answers
        # Keep the hold through more than one normal two-second poll.
        time.sleep(5.0)
        require(gate.newer_kind_answers == asked, f"the node read the held database again: {gate.newer_kind_answers} > {asked}")
        require(owner.row("from-a-newer-lastdb") is None, "the node applied an entry it reported as unknown")
        owner.node.stop()
        gate.newer_kind_database = None
        owner.node.start()
        wait("the entry to arrive once its kind is known",
             lambda: held((owner.row("from-a-newer-lastdb") or {}).get("record") or {}).get("note") == "followed")
        require("Upgrade LastDB" not in status_of(owner)[1], "the hold survived the start that knows the kind")
        print("An entry of an unknown kind held its database with 'this database needs a newer LastDB'; "
              "nothing of it was applied, and a start that knows the kind took it.", flush=True)
        return {"answers_with_the_unknown_kind": asked}
    finally:
        try:
            owner.node.stop()
        finally:
            owner.node.environment["LASTDB_RELAY_URL"] = old_url
            gate.server.shutdown()
            gate.server.server_close()
        owner.node.start()
