"""Step 5 of shared_database_proof.py: every device applies the record rule.

An owner device decides a proposal with one rule (`mutation_log::proposal_may_write`): a `write`
member may change any record, a `submit` member may create a record and change one it created, and
the record must be in the state the proposal expects. A member's device runs the same rule on its
own proposal before it signs it, from what its replica holds (docs/designs/acceptance-rules.md,
section 3a). A change the owner would not accept is refused at once, with the reason, and is never
sent. A change that passes is sent, and the owner decides it as before.

A and B hold `submit` here: their `write` grants ended.

- B's replace and delete of `k1`, which A created, are refused on B's own device, on `submit` and on
  `change`: HTTP 403 `not_record_creator`.
- A stale change is refused the same way: A's replace of `k1` at a revision the record does not have,
  and A's create of `k1`, which exists: HTTP 409 `expected_state_mismatch`.
- A refused change is unknown to `submission_status`. After the next entries crossed the relay in
  both directions, the relay holds the stream of the device through the same number, and the owner
  signed no `heads` entry: it never held a proposal to decline.
- A's replace of its own `k1` is sent and published.
- The owner grants B `write`. The replace of `k1` that B's device refused is then sent and
  published, and every node holds it, created by A and updated by B. A's next replace of its own
  record is published again, so the later steps find `k1` as A wrote it.
"""
import uuid

from record_runs import held, require
from shared_proof_relay import held_entries, stream_head

NOT_CREATOR = (403, "not_record_creator")
STATE = (409, "expected_state_mismatch")


def refused(member, action, mutation_type, key, record, expected, want, schema):
    """`member` asks for a change its own device refuses with `want`. The id it named and the message."""
    mutation = {"type": "mutation", "schema": schema, "key_value": {"hash": key},
                "mutation_type": mutation_type, "expected": expected}
    if record is not None:
        mutation["record"] = record
    mid = str(uuid.uuid4())
    status, reply = member.post("/v1/x/databases", {
        "action": action, "database": member.db, "mutation": mutation, "idempotency_key": mid})
    error = reply.get("error") or {}
    require((status, error.get("code")) == want and error.get("message"),
            f"{member.name} {action} {mutation_type} {key}: HTTP {status} {reply!r}, expected {want!r}")
    known = member.status(mid)
    require(known == "unknown", f"{member.name} knows the refused change {mid} as {known!r}")
    return mid, error["message"]


def declines(relay, pub):
    """How many `heads` entries the owner holds on the relay. The owner signs one to decline a proposal."""
    entries, _ = held_entries(relay, pub, pub.db)
    return sum(1 for entry in entries if entry.get("kind") == "heads")


def role_of(member):
    """The role the grants this node holds give it in the database now."""
    rows = member.act(action="list")["databases"]
    return next(((row.get("selfAccess") or {}).get("role") for row in rows if row["id"] == member.db), None)


def own_replace(a, members, kit, note, label):
    """A replaces `k1`, which it created: sent and published."""
    revision = {"type": "revision", "revision": a.row("k1")["revision"]}
    kit.proposals[label] = (a, a.propose("replace", "k1", {"id": "k1", "note": note}, revision))
    kit.settle({label: kit.proposals[label]}, {label: "published"})
    return revision


def prove_record_rule(pub, a, b, members, kit, relay, write_until_ms):
    """5. A member's device refuses the change the owner would not accept, and sends the one it would."""
    before = {member.name: stream_head(relay, member, pub.db) for member in (a, b)}
    declined = declines(relay, pub)
    current = {"type": "revision", "revision": b.row("k1")["revision"]}
    theirs = {"id": "k1", "note": "from-b"}
    messages = {
        "submit replace": refused(b, "submit", "replace", "k1", theirs, current, NOT_CREATOR, kit.schema)[1],
        "change replace": refused(b, "change", "replace", "k1", theirs, current, NOT_CREATOR, kit.schema)[1],
        "submit delete": refused(b, "submit", "delete", "k1", None, current, NOT_CREATOR, kit.schema)[1],
        "create of a record that exists": refused(
            a, "submit", "create", "k1", {"id": "k1", "note": "again"}, {"type": "absent"}, STATE, kit.schema)[1],
    }
    # A's own change is sent and published. Its entry and the owner's cross the relay, so every
    # device ran a turn after the refusals.
    stale = own_replace(a, members, kit, "a1b", "a-replace-k1")
    kit.converge(members, "k1", "a1b", a.key, a.key)
    messages["replace at a stale revision"] = refused(
        a, "submit", "replace", "k1", {"id": "k1", "note": "stale"}, stale, STATE, kit.schema)[1]
    marker = {"id": "rule-turn", "note": "after-the-refusals"}
    kit.proposals["a-create-rule-turn"] = (a, a.propose("create", "rule-turn", marker, {"type": "absent"}))
    kit.settle({"a-create-rule-turn": kit.proposals["a-create-rule-turn"]}, {"a-create-rule-turn": "published"})
    kit.converge(members, "rule-turn", "after-the-refusals", a.key, a.key)
    after = {member.name: stream_head(relay, member, pub.db) for member in (a, b)}
    require(after[b.name] == before[b.name], f"B's stream on the relay moved from {before[b.name]} to {after[b.name]}")
    require(after[a.name] == before[a.name] + 2,
            f"A sent two changes and its stream on the relay went from {before[a.name]} to {after[a.name]}")
    require(declines(relay, pub) == declined,
            f"the owner signed a decline: {declined} heads entries before, {declines(relay, pub)} after")
    require(held(b.row("k1")["record"]).get("note") == "a1b", "a refused change reached a record")

    # The same change by a `write` member is sent and published.
    pub.act(action="grant", database=pub.db, grantee=b.key, role="write", until_ms=write_until_ms)
    kit.wait("B to hold its write grant", lambda: role_of(b) == "write")
    current = {"type": "revision", "revision": b.row("k1")["revision"]}
    kit.proposals["b-replace-k1"] = (b, b.propose("replace", "k1", theirs, current))
    kit.settle({"b-replace-k1": kit.proposals["b-replace-k1"]}, {"b-replace-k1": "published"})
    kit.converge(members, "k1", "from-b", a.key, b.key)
    sent = stream_head(relay, b, pub.db)
    require(sent == before[b.name] + 1, f"B's stream on the relay is at {sent}, expected {before[b.name] + 1}")
    own_replace(a, members, kit, "a2", "a-replace-k1-again")
    kit.converge(members, "k1", "a2", a.key, a.key)
    print(f"5. at submit, B's own device refused its change of A's record {NOT_CREATOR}, and A's a stale change "
          f"{STATE}: {messages!r}. Nothing of them was signed or sent: B's stream on the relay stayed at "
          f"{before[b.name]} and the owner signed no decline ({declined} before and after). A's own changes "
          f"were published. With a write grant the same change by B was sent and published", flush=True)
    return {"refused": messages, "codes": {"creator": NOT_CREATOR, "state": STATE},
            "b_stream": {"before": before[b.name], "after_refusals": after[b.name], "after_write": sent},
            "owner_declines": declined}
