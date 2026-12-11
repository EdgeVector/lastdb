"""Step 8b (before the relay cleanup, which sweeps its database too): share a database with the `lastdb share` commands alone, and end a member's access.

The publisher makes a database, a link and a grant; the member accepts the link; the
publisher lists the members and removes one. Every sharing call is the `lastdb` CLI on the
owner socket (`share link|accept|grant|members|remove`, `db create`), the same node code the
`databases` extension runs. Record calls (schema, write, read) use the app socket.

The grant period is 30 seconds (the hidden `--period-seconds` flag), so the proof sees both
the renewal and the end in a minute. The checks:

1. The member holds no grant after it accepts the link. `grant` (by contact file) gives it `submit`.
2. The member reads the seed record, and its proposal is published.
3. `members` lists the member, and the owner's node renews the grant (the access end moves ahead).
4. `remove` prints the end time of the access and says it cannot end sooner. A second call prints
   the same time. `members` shows renewal stopped and the same end.
5. After that end the member is gone from `members`, its write is refused, and the end never moved:
   renewal stopped.
"""
import json
import os
import subprocess
import time
import uuid

from record_runs import definition, require
import v1_records as v1
from shared_proof_restore import cli

SCHEMA = "relayproof/Note"
PERIOD_S = 30
SLACK_S = 8


def run(device, *arguments):
    """`lastdb` against the running daemon of `device`: exit code, stdout, stderr."""
    keep = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
    env = {name: value for name, value in os.environ.items() if name in keep or not name.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(device.node.socket), LASTDB_HOME=str(device.node.home))
    done = subprocess.run([str(device.cli), *arguments], capture_output=True, text=True, timeout=180,
                          check=False, env=env)
    return done.returncode, done.stdout, done.stderr


def members_of(pub, database):
    return {row["nodeKey"]: row for row in cli(pub, "share", "members", database, "--json")["members"]}


def now_ms():
    return int(time.time() * 1000)


def prove_share_cli(pub, member, wait):
    """Run the whole flow with `member` as the person who is invited."""
    keep_db = member.db
    database = cli(pub, "db", "create", "share-cli", "--json")["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Share CLI proof ",
                        field_keys={"note": {"alternate_key": True}})
    schema.pop("source", None)
    pub.act(action="declare_schema", database=database, schema=schema)
    seed = v1.create_item(SCHEMA, {"hash": "seed"}, {"id": "seed", "note": "seed"}, database=database)
    status, reply = pub.post("/v1/write", {"mutations": [seed]})
    require(status == 200, f"share cli: seed write: HTTP {status} {reply!r}")

    link = cli(pub, "share", "link", database)["link"]
    cli(member, "share", "accept", "--link", link, "--name", "share-cli")
    member.db = database
    require(member.key not in members_of(pub, database), "share cli: the member holds a grant before the owner grants")

    # 1. Grant by contact file, `submit`, one period of 30 seconds renewed for a day.
    contact = str(member.node.root / "contact.txt")
    granted = cli(pub, "share", "grant", database, "--member", contact, "--role", "submit",
                  "--days", "1", "--period-seconds", str(PERIOD_S), "--json")
    require(granted["role"] == "submit" and granted["databaseId"] == database, f"share cli: grant reply {granted!r}")
    first_end = granted["until_ms"]
    require(0 < first_end - now_ms() <= PERIOD_S * 1000 + 2000, f"share cli: the grant end is not one period ahead: {granted!r}")
    code, _, _ = run(pub, "share", "grant", database, "--member", member.key, "--role", "bogus")
    require(code != 0, "share cli: an unknown role was accepted")

    # 2. The member reads and its proposal is published.
    wait("the member to hold the seed record", lambda: member.row("seed"))
    mid = member.propose("create", "k1", {"id": "k1", "note": "from-cli-member"}, {"type": "absent"})
    wait("the member's proposal to be published", lambda: member.status(mid) == "published")
    wait("the publisher to hold k1", lambda: pub.post("/v1/read", {"reads": [
        v1.point(SCHEMA, {"hash": "k1"}, database=database)]})[1].get("results", [{}])[0].get("records"))

    # 3. `members` lists it, and the owner's node renews the grant without a call.
    listed = members_of(pub, database)[member.key]
    require(listed["role"] == "submit" and listed["renew_until_ms"] > now_ms(), f"share cli: members row {listed!r}")
    code, table, _ = run(pub, "share", "members", database)
    require(code == 0 and member.key in table and "renews until" in table, f"share cli: members table:\n{table}")
    wait("the grant to be renewed", lambda: members_of(pub, database)[member.key]["until_ms"] > first_end,
         seconds=PERIOD_S * 3)

    # 4. Remove prints the end of the access.
    removed = cli(pub, "share", "remove", database, "--member", member.key, "--json")
    ends_ms = removed["access_ends_ms"]
    require(removed["renewal_stopped"] is True and removed["removed"] == member.key, f"share cli: remove {removed!r}")
    require(0 < ends_ms - now_ms() <= PERIOD_S * 1000 + 2000, f"share cli: the printed end is not within one period: {removed!r}")
    code, text, _ = run(pub, "share", "remove", database, "--member", member.key)
    require(code == 0 and removed["access_ends_at"] in text and "cannot end a grant earlier" in text,
            f"share cli: the text of remove does not state the end time {removed['access_ends_at']}:\n{text}")
    stopped = members_of(pub, database)[member.key]
    require(stopped["renew_until_ms"] <= now_ms() and stopped["until_ms"] == ends_ms,
            f"share cli: renewal did not stop at the printed end: {stopped!r} vs {removed!r}")
    code, text, _ = run(pub, "share", "members", database)
    require("stopped (removed)" in text, f"share cli: the members table does not show the removal:\n{text}")

    # 5. After the end the member is gone, cannot write, and the end never moved.
    time.sleep(max(0.0, ends_ms / 1000 + SLACK_S - time.time()))
    wait("the member to leave the members", lambda: member.key not in members_of(pub, database))
    status, reply = member.write("create", "k2", {"id": "k2", "note": "after-end"}, {"type": "absent"}, str(uuid.uuid4()))
    require(status not in (200, 202), f"share cli: the member still writes after the end: HTTP {status} {reply!r}")
    time.sleep(PERIOD_S + SLACK_S)
    require(member.key not in members_of(pub, database), "share cli: the grant was renewed after remove")
    member.db = keep_db
    print(f"15. share CLI: link, accept, grant (submit), members, remove; access ended at "
          f"{removed['access_ends_at']} and was not renewed", flush=True)
    return {"database": database, "first_end_ms": first_end, "access_ends_at": removed["access_ends_at"],
            "renewal_stopped": True, "member_left": True}
