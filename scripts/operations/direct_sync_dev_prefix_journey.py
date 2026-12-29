"""Live DEV proof journey for per-snapshot prefix rotation and grant revocation."""
from __future__ import annotations

import hashlib
import time

from direct_sync_dev_journeys import start_fresh, verified
from direct_sync_dev_nodes import converge, wait
from record_runs import require


def restore_traced_path(path, owner, database, db_prefix):
    """Restore a redacted Direct Sync trace path (legacy or prefixed) in memory."""
    if not isinstance(path, str):
        return None
    traced = f"r2-sync/v1/o/{hashlib.sha256(owner.encode()).hexdigest()}/"
    legacy = traced + (f"d/{database}/" if database is not None else "")
    if path.startswith(legacy):
        return f"r2-sync/v1/o/{owner}/" + path[len(traced):]
    if db_prefix:
        p_traced = f"r2-sync/v1/p/{hashlib.sha256(db_prefix.encode()).hexdigest()}/"
        if path.startswith(p_traced):
            return f"r2-sync/v1/p/{db_prefix}/" + path[len(p_traced):]
    return None


def trigger_snapshot(owner, database):
    """Queue a manual Direct Sync snapshot via the daemon control API."""
    reply, status = owner.node.call("/api/v2/backup/snapshot", {"database": database})
    require(status in (200, 202), f"owner manual snapshot failed: HTTP {status} {reply}")


def prove_prefix_rotation_and_revocation(proof):
    """Prove that a snapshot rotates the R2 prefix, cuts off an expired member, and lets
    both an active member and an offline second owner device switch seamlessly via DynamoDB."""
    owner, restored, member = proof.owner, proof.restored, proof.member
    database = proof.databases[0]
    before = owner.progress_info(database)
    old_prefix = before.get("prefix")
    old_epoch = before.get("prefix_epoch", 0)

    # Add a short-lived member whose grant will expire before the snapshot rotation.
    revoked, _ = start_fresh(proof, "revoked")
    until = int(time.time() * 1000) + 15_000
    reply = owner.act(
        action="grant",
        database=database,
        grantee=revoked.key,
        role="read",
        until_ms=until,
    )
    require(reply.get("until_ms") == until, "short-lived grant was not acknowledged")
    proof.join(revoked, database)
    converge((revoked,), database, proof.expected[database], (owner,))

    # Stop the second owner device so it is offline across the prefix rotation.
    restored.node.stop()
    try:
        # Wait until the short-lived member's grant has expired.
        while int(time.time() * 1000) <= until + 2_000:
            time.sleep(0.5)

        trigger_snapshot(owner, database)

        def rotated():
            info = owner.progress_info(database)
            new_prefix = info.get("prefix")
            new_epoch = info.get("prefix_epoch", 0)
            return (
                bool(new_prefix)
                and new_prefix != old_prefix
                and new_epoch > old_epoch
                and owner.drained(database)
            )

        wait("owner snapshot to rotate prefix", rotated, (owner,))
        after = owner.progress_info(database)
        new_prefix = after["prefix"]
        new_epoch = after["prefix_epoch"]

        # Write a new record after the prefix rotation.
        proof.write(owner, database, "post-rotation", "visible-only-on-new-prefix")

        # Active member must automatically switch to the new prefix and read the new record.
        converge((owner, member), database, proof.expected[database])
        wait(
            "member to switch to rotated prefix",
            lambda: member.progress_info(database).get("prefix") == new_prefix,
            (owner, member),
        )
    finally:
        if restored.node.process is None:
            restored.start()

    # Offline second owner device must look up the new prefix in DynamoDB and catch up.
    converge((restored,), database, proof.expected[database], (owner,))
    wait(
        "offline owner device to catch up to rotated prefix",
        lambda: restored.progress_info(database).get("prefix") == new_prefix,
        (owner, restored),
    )

    # Revoked member must NOT learn the new prefix or receive the post-rotation record.
    for _ in range(10):
        revoked.wake()
        time.sleep(0.3)
    require(
        revoked.progress_info(database).get("prefix") != new_prefix,
        "expired member learned the rotated prefix",
    )
    require(
        revoked.row("post-rotation", database) is None,
        "expired member read a record written after prefix rotation",
    )

    return verified(
        {
            "prefix_rotated": new_prefix != old_prefix and new_epoch > old_epoch,
            "active_member_followed": member.progress_info(database).get("prefix") == new_prefix,
            "offline_owner_caught_up": restored.progress_info(database).get("prefix") == new_prefix,
            "expired_member_cut_off": revoked.row("post-rotation", database) is None,
        },
        direct_r2_read_verified=True,
        prefix_epoch_before=old_epoch,
        prefix_epoch_after=new_epoch,
        database=database,
    )
