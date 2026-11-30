"""The start of a node that holds many received databases.

Every database of a node opens when the node starts, with the one open of the node, and a node
may register 32 received databases. This step registers 32 on one member and prints how long the
start of that node takes with them, beside its start with one.

The member accepts the 31 new links before the owner granted it anything. Each of those databases
waits, with its store closed, until its grant arrives (`shared_proof_waiting`): the count of open
databases does not move at the accepts, and the turn after the grants opens all of them.
"""
import re
import time

from record_runs import require
from shared_proof_waiting import GRANT, waiting

RECEIVED = 32
OPENED = re.compile(r"lastdbd: opened (\d+) databases in (\d+) ms")


def timed_start(member):
    """Stop and start `member`. The databases it opened, the open time the node printed, and the
    seconds until it answered."""
    member.node.stop()
    started = time.monotonic()
    member.node.start()
    seconds = round(time.monotonic() - started, 2)
    lines = OPENED.findall((member.node.output / "node.log").read_text(errors="replace"))
    require(lines, f"{member.name} printed no line of the databases it opened")
    count, open_ms = lines[-1]
    return {"databases": int(count), "open_ms": int(open_ms), "serving_after_seconds": seconds}


def prove_many_received(pub, member, wait, relay):
    """10. A member that received 32 databases opens every one of them when it starts."""
    if relay.deployed:
        # The run against a deployed relay leaves no databases behind that it does not sweep.
        return None
    one = timed_start(member)
    made = []
    for index in range(RECEIVED - 1):
        created = pub.act(action="create", name=f"many-{index}", sharingMode="whole_database")
        database = created["database"]["id"]
        link = pub.act(action="share_link", database=database)["link"]
        accepted = member.act(action="accept", link=link)["database"]
        require(accepted["id"] == database, f"{member.name} accepted {accepted!r}, not {database}")
        made.append(database)
    # No grant yet: every one of them waits, and none is open.
    found = waiting(member)
    require(sorted(found) == sorted(made) and all(cause.startswith(GRANT) for cause in found.values()),
            f"{member.name} accepted {len(made)} links with no grant, and {len(found)} databases wait: {found!r}")
    until_ms = int(time.time() * 1000) + 3_600_000
    for database in made:
        pub.act(action="grant", database=database, grantee=member.key, role="read", until_ms=until_ms)
    wait(f"{member.name} to open the {len(made)} databases after their grants", lambda: not waiting(member))
    # A 33rd is refused: the registry of received databases holds 32.
    created = pub.act(action="create", name="many-over", sharingMode="whole_database")
    link = pub.act(action="share_link", database=created["database"]["id"])["link"]
    status, reply = member.post("/v1/x/databases", {"action": "accept", "link": link})
    require(status == 400, f"{member.name} accepted a 33rd received database: HTTP {status} {reply!r}")
    many = timed_start(member)
    require(many["databases"] == one["databases"] + RECEIVED - 1,
            f"{member.name} opened {many['databases']} databases at its start, after {one['databases']} "
            f"with one received database and {RECEIVED - 1} more accepted")
    wait(f"{member.name} to hold the seed record after the start", lambda: member.row("seed"))
    print(f"10. {member.name} accepted {len(made)} links before their grants: {len(found)} databases waited with "
          f"their stores closed, and all opened after the grants", flush=True)
    print(f"10. {member.name} holds {RECEIVED} received databases and opened {many['databases']} databases "
          f"at its start in {many['open_ms']} ms (serving after {many['serving_after_seconds']} s); with one "
          f"received database it opened {one['databases']} in {one['open_ms']} ms (serving after "
          f"{one['serving_after_seconds']} s)", flush=True)
    return {"one_received": one, "many_received": many}
