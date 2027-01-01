"""Devices that are away while the log of a database moves, and readers whose access ends."""
from __future__ import annotations

import time

from direct_sync_dev_nodes import SCHEMA, wait
from record_runs import require
import v1_records as v1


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


def shows_installed(devices, db):
    """The status of each device says that it installed the snapshot it holds."""
    def state(device):
        sync = device.node.call("/api/status")[0]["status"]["cloud_sync"]
        return sync["databases"].get(db, {}).get("snapshot", {}).get("state")

    return [state(device) for device in devices] == ["installed"] * len(devices)


def write_away(device, db):
    """A device stops, writes a note and a file with no relay in reach, and stops again. Returns the new records."""
    device.node.stop()
    if not device.local:
        return {}
    relay = device.node.environment["LASTDB_RELAY_URL"]
    device.node.environment["LASTDB_RELAY_URL"] = "http://127.0.0.1:9"
    device.start()
    source = device.node.root / "written-away.bin"
    source.write_bytes(b"synthetic file written with no relay in reach")
    try:
        device.write_note(db, "note-away", "written-away")
        item = v1.create_item(SCHEMA, {"hash": "file-away"}, {"id": "file-away", "note": "file"}, database=db,
                              file={"path": str(source), "media_type": "application/octet-stream"})
        reply = device.node.call("/app/write", v1.contract.write_request([item]))[0]
        require(reply.get("status") == "applied", "a write with no relay in reach was not applied")
        require(not device.drained(db), "a write left the device with no relay in reach")
    finally:
        source.unlink(missing_ok=True)
        device.node.stop()
        device.node.environment["LASTDB_RELAY_URL"] = relay
    return {"note-away": ("written-away", device.key), "file-away": ("file", device.key)}
