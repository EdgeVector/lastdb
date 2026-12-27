"""Journey bodies for the live DEV Direct Sync proof."""
from __future__ import annotations

import time

from direct_sync_dev_nodes import (
    WAIT_SECONDS, DirectHome, converge, wait,
)
from record_runs import require
from shared_proof_multi_writer import attached_file, attached_write


def until_ms(hours=1):
    return int(time.time() * 1000) + hours * 3_600_000


def prove_multi_db_owned(owner):
    """a. Two owned databases sync on an auto-enabled direct-R2 home."""
    owner.require_direct_marker()
    names = ("direct-sync-a", "direct-sync-b")
    databases = []
    for name in names:
        created = owner.act(action="create", name=name)["database"]["id"]
        owner.declare(created)
        owner.db = created
        owner.write_note(f"{name}-seed", f"seed-{name}")
        databases.append(created)
    for name, database in zip(names, databases):
        wait(f"direct-R2 ready journal for {database[:12]}",
             lambda db=database: owner.progress_ready(db), WAIT_SECONDS)
        owner.db = database
        converge((owner,), f"{name}-seed", f"seed-{name}",
                 owner.key, owner.key, database=database)
    return {
        "passed": True,
        "auto_enabled": True,
        "database_count": len(databases),
        "databases": [database[:12] for database in databases],
        "direct_r2_read_verified": True,
    }, databases


def prove_fresh_restore(args, out, owner, databases):
    """b. Second device restores both databases from the recovery phrase."""
    require(owner.phrase, "owner recovery phrase missing")
    restored = DirectHome("restored", args, out)
    report = restored.restore_direct(owner.phrase)
    restored.enroll()
    restored.start()
    restored.require_direct_marker()
    restored_ids = {row["database_id"] for row in report["databases"]}
    require(set(databases).issubset(restored_ids),
            f"restore missed owned databases: got {sorted(x[:12] for x in restored_ids)}")
    for database in databases:
        name = "direct-sync-a" if database == databases[0] else "direct-sync-b"
        restored.db = database
        converge((owner, restored), f"{name}-seed", f"seed-{name}",
                 owner.key, owner.key, database=database)
    return {
        "passed": True,
        "restored_database_count": len(report["databases"]),
        "direct_r2_read_verified": True,
    }, restored


def prove_shared_member(args, out, owner, database):
    """c. Member joins via owner_locator, proposes, owner publishes, both converge."""
    member = DirectHome("member", args, out)
    member.init_home()
    member.enroll()
    member.start()
    member.require_direct_marker()
    owner.db = database
    member.db = database
    link = owner.act(action="share_link", database=database)["link"]
    require(isinstance(link, str) and link, "owner share link missing")
    owner.act(action="grant", database=database, grantee=member.key, role="submit",
              until_ms=until_ms())
    member.act(action="accept", link=link)
    converge((member,), "direct-sync-a-seed", "seed-direct-sync-a", owner.key, owner.key,
             database=database)
    proposal = member.propose("member-write", "from-member")
    def settled():
        owner.row("direct-sync-a-seed", database=database)
        status = member.status(proposal)
        return status if status in ("published", "not_accepted") else None

    require(wait("owner to publish member proposal", settled) == "published",
            "member proposal was not published")
    converge((owner, member), "member-write", "from-member", member.key, member.key,
             database=database)
    return {
        "passed": True,
        "member_published": True,
        "owner_locator_share": True,
        "direct_r2_read_verified": True,
    }, member, link


def prove_public_any_read(args, out, owner, database, share_link):
    """d. Unregistered classic reader reads via owner_locator + R2 read origin."""
    reader = DirectHome("reader", args, out, classic=True)
    reader.init_home()
    reader.start()
    reader.require_classic()
    owner.db = database
    owner.act(action="grant", database=database, grantee="any", role="read",
              until_ms=until_ms())
    # Refresh the link after the public grant so the reader joins with current rights.
    link = owner.act(action="share_link", database=database)["link"] or share_link
    reader.db = database
    reader.act(action="accept", link=link)
    converge((reader,), "direct-sync-a-seed", "seed-direct-sync-a", owner.key, owner.key,
             database=database)
    member_row = owner.row("member-write", database=database)
    require(member_row, "owner lost member-write before public read check")
    converge((reader,), "member-write", "from-member",
             member_row["created_by"], member_row["updated_by"], database=database)
    return {
        "passed": True,
        "unenrolled_reader": True,
        "owner_locator_share": True,
        "direct_r2_read_verified": True,
    }, reader


def prove_attachment(owner, readers, database):
    """e. Small attachment written on direct-R2; readers fetch via B2 attachment route."""
    owner.db = database
    for reader in readers:
        reader.db = database
    attached_write(owner)
    wait("owner attachment readable locally", lambda: attached_file(owner) == b"record file written by an org member")
    for reader in readers:
        wait(f"{reader.name} attachment through B2",
             lambda node=reader: attached_file(node) == b"record file written by an org member")
    return {
        "passed": True,
        "attachment_bytes": len(b"record file written by an org member"),
        "readers": [reader.name for reader in readers],
        "direct_r2_read_verified": True,
    }
