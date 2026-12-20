"""A linked file disappears before Cloud enrollment and returns after a fresh restore."""
import hashlib
import http.client
import os
from pathlib import Path

from personal_proof_blobs import list_blobs
from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import ALPHA, ENVELOPE_OVERHEAD, FIELDS, SCHEMAS, create, expect, wait
from personal_proof_snapshot import last_record
from personal_proof_status import sweep_now
from record_runs import definition, require, system_seed
from shared_proof_relay import enroll_publisher
import v1_records as v1


def read_link(device, **options):
    key = create(ALPHA, "returning", "returning")["key"]
    rows = v1.read_items(device.node, [v1.point(ALPHA, key, **options)])[0]["records"]
    require(len(rows) == 1 and rows[0].get("file"), "the returning attachment lost its record")
    return rows[0]["file"]


def missing(device):
    info = read_link(device)
    return info.get("missing") is True and info.get("local") is None


def enroll_with_link(a, state, out):
    relay = a.node.environment.pop("LASTDB_RELAY_URL")
    a.start()
    for schema in SCHEMAS:
        system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Snapshot proof "))
    source = out.resolve() / "returning.bin"
    held = os.urandom(256 * 1024)
    with source.open("xb") as stream:
        stream.write(held)
    item = create(ALPHA, "returning", "returning")
    item["file"] = {"path": str(source), "name": source.name, "media_type": "application/octet-stream"}
    a.write([item])
    expect(state, ALPHA, "returning", "returning")
    require(read_link(a)["local"] == str(source), "file was not linked before enrollment")
    a.stop()
    source.unlink()
    a.node.environment["LASTDB_RELAY_URL"] = relay
    a.start()
    enroll_publisher(a)
    wait("the first snapshot and signed missing notice",
         lambda: a.synced_up() and not a.spool_state()["snapshot_required"] and missing(a), seconds=300)
    require(not any(f["path"].startswith("attachments/data/") for f in last_record(a)["manifest"]["files"]),
            "a missing file was advertised as downloadable")
    print("   First backup completed and the missing file update reached the relay", flush=True)
    return source, held


def receiver_metadata(device, process):
    """A covering snapshot can restart the owner socket inside the same process."""
    require(device.node.process is process and process.poll() is None, "receiving node exited during catch-up")
    pending = device.log_dir() / "restore-pending"
    if pending.exists():
        return None
    try:
        info = read_link(device)
    except FileNotFoundError as error:
        # AF_UNIX connect has no filename. A filesystem error must stay visible.
        if error.filename is not None:
            raise
        return None
    except (ConnectionRefusedError, ConnectionResetError, http.client.RemoteDisconnected):
        return None
    return None if pending.exists() else info


def recover_original(a, c, source, held, gets):
    process = c.node.process
    earlier = wait("C's socket after catch-up", lambda: receiver_metadata(c, process))
    require(earlier.get("missing") is True and earlier["local"] is None,
            "a missing file changed status during catch-up")
    with source.open("xb") as stream:
        stream.write(held)
    a.snapshot_now()
    wait("the writer to acknowledge the repair", a.synced_up)
    sweep_now(a)

    def repaired():
        before = gets(c)
        info = receiver_metadata(c, process)
        if info is None or info.get("missing"):
            return False
        require(info["local"] is None and gets(c) == before, "repair fetched the file before it was opened")
        return True

    wait("C to serve the repaired file metadata after cleanup", repaired)
    before = gets(c)
    folder = (c.out / "recovered").resolve()
    folder.mkdir(mode=0o700)
    saved = read_link(c, file=True, file_dir=str(folder))
    path = folder / hashlib.sha256(held).hexdigest()
    require(Path(saved["path"]) == path and not path.is_symlink() and path.read_bytes() == held
            and gets(c) > before, "could not open the repaired file after cleanup")
    print("   The next snapshot repaired the file and C downloaded it only on request", flush=True)


def after_repair(relay, a, c, source, held, named, verify_storage):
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
