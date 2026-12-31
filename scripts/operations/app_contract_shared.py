"""The case of the `shared-` behaviors of the app contract: an owner and its members on a local relay.

Every call is an app's: the app socket, its app id, its grant.

- `shared-write`: the write call of the owner is applied; the same call of a member who may only submit
  is pending with its mutation id, and `write_status` answers published once it is in; of two members
  who propose one new key, one is published and the other is not accepted; the call of a member who may
  only read is refused.
- `shared-read`: every node reads each applied and published record with its writer, and a member still
  reads them after it restarts.
"""
from pathlib import Path
import sys
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from member_node import Member, converge, dump  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import Relay, wait  # noqa: E402
from record_runs import held, require  # noqa: E402

BEHAVIORS = ("shared-read", "shared-write")
FINAL = ("published", "not_accepted")
GRANT_MS = 3_600_000


def settled(member, mid):
    """The final answer of `write_status` for one proposal."""
    def final():
        status = member.write_status(mid)
        return status if status in FINAL else None
    return wait(f"a final status of {member.name}'s proposal", final)


def prove(owner, a, b, reader):
    nodes = (owner, a, b, reader)
    owner.create_database("shared", "App contract ")
    owner.put("seed", "seed")
    until_ms = int(time.time() * 1000) + GRANT_MS
    for member, role in ((a, "submit"), (b, "submit"), (reader, "read")):
        member.join(owner)
        owner.act(action="grant", database=owner.db, grantee=member.key, role=role, until_ms=until_ms)
    converge(nodes, "seed", "seed", owner.key)

    mid = a.propose("from-a", "one")
    require(settled(a, mid) == "published", "a member's proposal of a new key was not published")
    converge(nodes, "from-a", "one", a.key)

    # Two members propose one key. The publisher takes one of them.
    proposals = {member: member.propose("contested", member.name) for member in (a, b)}
    ends = {member: settled(member, mid) for member, mid in proposals.items()}
    require(sorted(ends.values()) == sorted(FINAL), f"two proposals of one key ended {sorted(ends.values())}")
    winner = next(member for member, end in ends.items() if end == "published")
    converge(nodes, "contested", winner.name, winner.key)

    status, reply = reader.send("from-reader", "no")
    require(status == 403, f"the write of a member who may only read: HTTP {status} {reply!r}")

    reader.stop()
    reader.start()
    for key, note in (("seed", "seed"), ("from-a", "one"), ("contested", winner.name)):
        row = reader.row(key)
        require(row and held(row["record"]).get("note") == note, f"the restarted member reads {row!r} at {key}")


def run(args):
    """Prove both behaviors on real nodes and a relay of its own."""
    out = args.output / "shared"
    out.mkdir(parents=True)
    relay = Relay(Path(args.relay_bin), out)
    nodes = [Member(name, args, out, relay) for name in ("owner", "submitter-a", "submitter-b", "reader")]
    try:
        relay.start()
        for node in nodes:
            node.start()
        prove(*nodes)
    except Exception:
        dump(nodes)
        raise
    finally:
        cleanup_owned(nodes, [relay])
    return list(BEHAVIORS)
