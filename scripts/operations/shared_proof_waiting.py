"""A database whose birth a node did not learn yet waits, and its store is not open.

The rule is the same for every database a node joins: its store opens once the node holds its birth.
While the relay lets the node read no birth (the owner made no grant yet), or cannot be reached, the
database is in the table of the node with the cause: `/api/status` (`databases.waiting`) and
`lastdb status` name it, and a request to it is refused with the cause (HTTP 503, or the item error
`busy` on `/app/read`). The turn that learns the birth installs the newest snapshot, when the relay
holds one, and opens the store. The node never restarts in place for a join.
"""
import time

from proof_catch_up_trail import RESTARTING
from record_runs import require

GRANT = "waiting for a grant"
RELAY = "waiting for the relay"


def table():
    """`shared_proof_table`, which reads the status and a record. It imports this module's users."""
    import shared_proof_table
    return shared_proof_table


def waiting(member):
    """The databases of `member` that wait: id -> cause."""
    databases, _ = table().status_of(member)
    return {row["id"]: row["error"] for row in databases["waiting"]}


def waits(member, database, cause, wait):
    """`database` waits on `member` with `cause`: the status names it, and a request to it is refused."""
    wait(f"{member.name} to say that {database[:8]} waits ({cause})",
         lambda: waiting(member).get(database, "").startswith(cause))
    _, shown = table().status_of(member)
    require(f"Database {database} is not open yet: {cause}" in shown,
            f"lastdb status of {member.name} does not name the waiting database: {shown!r}")
    status, text = table().read(member, database)
    require(status == 503 and cause in text,
            f"a read of a waiting database on {member.name} answered HTTP {status} {text[:300]}")
    return waiting(member)[database]


def restarts(member):
    return (member.out / "node.log").read_text(errors="replace").count(RESTARTING)


def join_without_the_relay(pub, member, gate, wait):
    """8f2. A member accepts a link while its relay cannot be reached: the database waits, and opens when
    the relay is back. The node does not restart."""
    created = pub.act(action="create", name="joined-cut-off")["database"]["id"]
    pub.act(action="grant", database=created, grantee=member.key, role="read",
            until_ms=int(time.time() * 1000) + 3_600_000)
    link = pub.act(action="share_link", database=created)["link"]
    before, pid = restarts(member), member.node.process.pid
    gate.open = False
    try:
        accepted = member.act(action="accept", link=link)["database"]
        require(accepted["id"] == created, f"{member.name} accepted {accepted!r}, not {created}")
        cause = waits(member, created, RELAY, wait)
    finally:
        gate.open = True
    # The store leaves the waiting table while it is still held for the snapshot
    # tail. A read in that window is refused. Wait until a request is accepted.
    # After the long restart/catch-up sequence (8f–8h), opening through the gate
    # has taken ~160s on CI; the default 150s budget is too tight (run 52065135790).
    wait(f"{member.name} to open {created[:8]} once the relay is back",
         lambda: created not in waiting(member) and table().read(member, created)[0] != 503,
         300)
    require(table().read(member, created)[0] != 503, f"{member.name} still refuses requests to {created[:8]}")
    require(restarts(member) == before and member.node.process.pid == pid,
            f"{member.name} restarted to join a database it accepted without its relay")
    print(f"8f2. {member.name} accepted a link while its relay could not be reached: the database waited "
          f"({cause[:80]}), a request to it was refused with HTTP 503, and it opened when the relay was back; "
          f"re-launches 0", flush=True)
    return {"cause": cause[:120], "relaunches": 0}
