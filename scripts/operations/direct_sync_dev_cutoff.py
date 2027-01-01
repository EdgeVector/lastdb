"""The end of a reader's access in the Direct Sync proof of owner devices."""
from __future__ import annotations

import time

from direct_sync_dev_nodes import wait
from record_runs import require


def cut_off(proof, db, until, before):
    """Both owner devices look after access ended at `until`. Waits until they and the member followed the moves.

    A device that was away at the end cannot know of the move, and would add one of its own later.
    """
    devices, since = (proof.owner, proof.restored, proof.member), {"place": None, "at": 0.0}

    def still():
        places = {(info.get("prefix"), info.get("prefix_epoch", 0)) for info in
                  (node.progress_info(db) for node in devices)}
        place = places.pop() if len(places) == 1 else None
        if place is None or place[1] <= before or place != since["place"]:
            since.update(place=place, at=time.monotonic())
            return None
        return time.monotonic() - since["at"] >= 5

    time.sleep(max(0, until - time.time()))
    wait("every device to settle after access ended", still, devices)
    nonce = proof.owner.node.call("/api/v2/backup/snapshot", {"database": db})[0]["nonce"]

    def ready():
        state = proof.owner.node.call(f"/api/v2/backup/snapshot?database={db}&nonce={nonce}")[0]
        require(not state.get("error"), f"the snapshot failed: {state!r}")
        return state.get("ready")

    wait("a complete snapshot after the cutoff", ready, devices)
    wait("every device at one place", still, devices)


def keep_trying(reader):
    """Let a reader look for the database again and again."""
    for _ in range(10):
        reader.wake()
        time.sleep(0.3)
