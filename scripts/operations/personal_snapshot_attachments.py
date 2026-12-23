"""Linked files disappear before enrollment and return while a restored device is offline."""
import hashlib
import http.client
import os
from pathlib import Path

from personal_proof_blobs import list_blobs
from personal_file_age import prepare_age
from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import (
    ALPHA, ENVELOPE_OVERHEAD, FIELDS, SCHEMAS, DeployedRelay, converged, create, delete, expect, replace, wait)
from personal_proof_snapshot import last_record
from personal_proof_status import sweep_now
from record_runs import definition, require, system_seed
from shared_proof_relay import enroll_publisher
import v1_records as v1


RETURNING, REMOVED = "returning", "removed-offline"
PRE_SYNC = "before-sync"


def read_links(device, records, **options):
    reads = [v1.point(ALPHA, create(ALPHA, key, key)["key"], **options) for key in records]
    result = {}
    for key, page in zip(records, v1.read_items(device.node, reads)):
        rows = page["records"]
        require(len(rows) == 1 and rows[0].get("file"), f"{key} lost its attachment")
        result[key] = rows[0]["file"]
    return result


def read_link(device, **options):
    return read_links(device, [RETURNING], **options)[RETURNING]


def missing(device, records=(RETURNING, REMOVED)):
    return all(info.get("missing") is True and info.get("local") is None
               for info in read_links(device, records).values())


def enroll_with_link(a, state, out):
    relay = a.node.environment.pop("LASTDB_RELAY_URL")
    a.start()
    for schema in SCHEMAS:
        system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Snapshot proof "))
    links, items = {}, []
    for record, size in ((RETURNING, 256 * 1024), (REMOVED, 8192), (PRE_SYNC, 16384)):
        source, held = out.resolve() / f"{record}.bin", os.urandom(size)
        with source.open("xb") as stream:
            stream.write(held)
        links[record] = source, held
        item = create(ALPHA, record, record)
        item["file"] = {"path": str(source), "name": source.name, "media_type": "application/octet-stream"}
        items.append(item)
        expect(state, ALPHA, record, record)
    a.write(items)
    metadata = read_links(a, links)
    for record, (source, _) in links.items():
        require(metadata[record]["local"] == str(source), "file was not linked before enrollment")
    original, payload = links.pop(PRE_SYNC)
    age = prepare_age(a, out)
    a.stop()
    for source, _ in links.values():
        source.unlink()
    a.node.environment["LASTDB_RELAY_URL"] = relay
    a.start()
    enroll_publisher(a)
    wait("the first snapshot and signed missing notices",
         lambda: a.synced_up() and not a.spool_state()["snapshot_required"] and missing(a), seconds=300)
    data = [f for f in last_record(a)["manifest"]["files"] if f["path"].startswith("attachments/data/")]
    require(len(data) == 1 and data[0]["bytes"] == len(payload) + ENVELOPE_OVERHEAD,
            "the first snapshot must include only the available pre-sync file")
    a.change([replace(ALPHA, PRE_SYNC, "new caption")])
    expect(state, ALPHA, PRE_SYNC, "new caption")
    wait("the caption change to reach the relay", a.synced_up)
    print("   First backup completed and both missing file updates reached the relay", flush=True)
    return links, (original, payload, data[0]["blob_id"]), age


def verify_pre_sync(b, state, pre_sync, gets):
    """The file and the edited caption have different versions in the same snapshot."""
    original, payload, _ = pre_sync
    before = gets(b)
    metadata = read_links(b, [PRE_SYNC])[PRE_SYNC]
    require(not metadata.get("missing") and metadata["local"] is None and metadata["size"] == len(payload)
            and gets(b) == before and b.snapshot() == state, "caption edit lost or fetched the pre-sync file")
    folder = (b.out / "pre-sync").resolve()
    folder.mkdir(mode=0o700)
    saved = read_links(b, [PRE_SYNC], file=True, file_dir=str(folder))[PRE_SYNC]
    expected = folder / hashlib.sha256(payload).hexdigest()
    require(Path(saved["path"]) == expected and not expected.is_symlink() and expected.read_bytes() == payload
            and gets(b) > before and original.read_bytes() == payload,
            "the pre-sync file no longer opens after a caption edit")
    print("   B restored the edited caption and opened the unchanged pre-sync file on demand.", flush=True)


def remove_pre_sync(a, c, state):
    # A deletion can add a tombstone to the native file store. Keep the file
    # live through the earlier empty-store checks on A and the fresh restore.
    removal = delete(ALPHA, PRE_SYNC)
    a.change([removal])
    del state[(ALPHA, removal["key"]["hash"])]
    wait("the pre-sync deletion on A and C", lambda: a.synced_up() and converged((a, c), state))


def edit_offline(b):
    """B's two edits predate either repair but cannot reach the relay until both repairs finish."""
    b.node.environment["LASTDB_RELAY_URL"] = DeployedRelay.OFFLINE_URL
    b.start()
    require(missing(b), "B must start offline with both files marked missing")
    expected = b.snapshot()
    edit, removal = replace(ALPHA, RETURNING, "edited-offline"), delete(ALPHA, REMOVED)
    expect(expected, ALPHA, RETURNING, "edited-offline")
    del expected[(ALPHA, removal["key"]["hash"])]
    b.change([edit, removal])
    spool = b.spool_state()
    require(spool["head"] == spool["acked"] + 2 and b.snapshot() == expected and missing(b, [RETURNING]),
            "B did not retain the unsent fields edit and deletion")
    b.stop()
    b.node.environment["LASTDB_RELAY_URL"] = b.relay.url
    return spool["head"]


def receiver_metadata(device, process, records):
    """A covering snapshot can restart the owner socket inside the same process."""
    require(device.node.process is process and process.poll() is None, "receiving node exited during catch-up")
    pending = device.log_dir() / "restore-pending"
    if pending.exists():
        return None
    try:
        info = read_links(device, records)
    except FileNotFoundError as error:
        # AF_UNIX connect has no filename. A filesystem error must stay visible.
        if error.filename is not None:
            raise
        return None
    except (ConnectionRefusedError, ConnectionResetError, http.client.RemoteDisconnected):
        return None
    return None if pending.exists() else info


def recover_original(a, c, links, gets):
    process = c.node.process
    earlier = wait("C's socket after catch-up", lambda: receiver_metadata(c, process, links))
    require(all(info.get("missing") is True and info["local"] is None for info in earlier.values()),
            "a missing file changed status during catch-up")
    for source, held in links.values():
        with source.open("xb") as stream:
            stream.write(held)
    a.snapshot_now()
    wait("the writer to acknowledge the repair", a.synced_up)
    sweep_now(a)

    def repaired():
        before = gets(c)
        metadata = receiver_metadata(c, process, links)
        if metadata is None or any(info.get("missing") for info in metadata.values()):
            return False
        for record, (_, payload) in links.items():
            info = metadata[record]
            require(info["size"] == len(payload) and info["local"] is None and gets(c) == before,
                    "repair changed the file size or downloaded bytes before opening")
        return True

    wait("C to serve the repaired file metadata after cleanup", repaired)
    open_repaired(c, links[RETURNING][1], gets)
    print("   The next snapshot repaired both files and C downloaded the first only on request", flush=True)


def open_repaired(device, held, gets):
    before = gets(device)
    folder = (device.out / "recovered").resolve()
    folder.mkdir(mode=0o700)
    saved = read_link(device, file=True, file_dir=str(folder))
    path = folder / hashlib.sha256(held).hexdigest()
    require(Path(saved["path"]) == path and not path.is_symlink() and path.read_bytes() == held
            and gets(device) > before, f"{device.name} could not open the repaired file after cleanup")


def reconnect_after_repair(relay, a, b, c, links, state, head, gets):
    """Make both automatic repairs observable before the earlier user edits can reach A."""
    files = last_record(a)["manifest"]["files"]
    data = [item for item in files if item["path"].startswith("attachments/data/")]
    removed_size = len(links[REMOVED][1]) + ENVELOPE_OVERHEAD
    removed = [item["blob_id"] for item in data if item["bytes"] == removed_size]
    require(len(data) == 3 and len(removed) == 1 and converged((a, c), state),
            "A and C must first have both repaired records and the original photo")
    require(list_blobs(relay, a, node_hex(a)).get(removed[0]) == removed_size,
            "the repaired attachment to be deleted was not on the relay")
    expect(state, ALPHA, RETURNING, "edited-offline")
    del state[(ALPHA, delete(ALPHA, REMOVED)["key"]["hash"])]
    b.start()
    process = b.node.process

    def sent():
        spool = b.spool_state()
        return spool is not None and spool["head"] == spool["acked"] >= head

    def merged():
        # An upload acknowledgement alone does not show B installed A's newer snapshot.
        received = receiver_metadata(b, process, [RETURNING])
        if not received or received[RETURNING].get("missing") or not converged((a, b, c), state):
            return False
        for device in (a, b, c):
            info = read_link(device)
            require(not info.get("missing") and info["size"] == len(links[RETURNING][1]),
                    f"{device.name} lost the repaired file when accepting the offline edit")
        return True

    wait("B to send its two offline changes", sent)
    wait("the offline edit and deletion on all three devices", merged)
    open_repaired(b, links[RETURNING][1], gets)
    verify_link_storage(a, c, *links[RETURNING])
    b.stop()
    c.stop()
    a.snapshot_now()
    sweep_now(a)
    require(a.snapshot() == state and removed[0] not in list_blobs(relay, a, node_hex(a)),
            "the covering snapshot did not retain the edits and retire the deleted attachment")
    print("   Both repairs arrived before B reconnected. All nodes kept B's edit and deletion.", flush=True)


def verify_repair(relay, a, b, c, links, state, gets, named, verify_storage):
    head = edit_offline(b)
    recover_original(a, c, links, gets)
    reconnect_after_repair(relay, a, b, c, links, state, head, gets)
    after_repair(relay, a, links, named, verify_storage)
    return {"missing_notice_repaired": True, "offline_edit_preserved": True, "offline_delete_preserved": True}


def verify_link_storage(a, c, source, held):
    """A file replacement can seal a deletion marker for the prior version."""
    require(source.read_bytes() == held and read_link(a, file=True)["path"] == str(source),
            "the writer no longer uses the original after repair")
    for device in (a, c):
        staged = device.log_dir() / "file-blobs"
        require(not staged.is_symlink() and (not staged.exists() or not any(staged.iterdir())),
                "repair left an encrypted upload copy")
        cas = device.store_dir() / "blobs"
        runs = cas / "runs"
        require(not cas.is_symlink() and runs.is_dir() and not runs.is_symlink(), "unsafe file store")
        files = list(runs.rglob("*"))
        require(not any(path.is_symlink() for path in files), "unsafe repair run")
        # Even all the metadata together must be smaller than one copy
        # of the newly repaired random bytes. A native row adds 29 bytes.
        size = sum(path.stat().st_size for path in files if path.is_file())
        require(size < len(held), "repair kept a second copy in the native file store")
        print(f"   {device.name} file-store runs total {size} bytes after repairing {len(held)} bytes", flush=True)


def after_repair(relay, a, links, named, verify_storage):
    _, held = links[RETURNING]
    objects = list_blobs(relay, a, node_hex(a))
    files = last_record(a)["manifest"]["files"]
    data = [item for item in files if item["path"].startswith("attachments/data/")]
    require(len(data) == 2 and all(objects.get(f["blob_id"]) == f["bytes"] for f in data)
            and not any(f["path"].startswith("blobs/") for f in files),
            "both attachment references must survive cleanup outside the database")
    repaired = [f for f in data if f["blob_id"] != named[1]]
    require(len(repaired) == 1 and repaired[0]["bytes"] == len(held) + ENVELOPE_OVERHEAD,
            "the snapshot must retain the photo and the repaired file")
    if relay.deployed:
        obj = repaired[0]
        verify_storage(relay, a, obj, ".backblazeb2.com", (None, obj["blob_id"], obj["bytes"]))
