"""Verify private cache retirement on the disposable DEV writer using its real B2 objects."""
import hashlib
import json
import os
import re
from urllib.parse import unquote, urlsplit

from personal_proof_blobs import list_blobs
from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import ALPHA, delete, wait
from personal_proof_segments import store_download
from personal_proof_snapshot import last_record
from personal_proof_status import sweep_now
from personal_snapshot_attachments import RETURNING, receiver_metadata
from personal_proof_trim import relay_post
from record_runs import require


def verify_storage(relay, device, obj, suffix, named=None, cache=None):
    request = {"database_id": device.database, "blob_id": obj["blob_id"]}
    status, answer = relay_post(relay, device, device.database, node_hex(device), "/relay/v5/blob/get", request)
    require(status == 200 and answer.get("blob_id") == obj["blob_id"] and answer.get("bytes") == obj["bytes"],
            "the referenced object could not be located after cleanup")
    try:
        url = urlsplit(answer["url"])
    except (KeyError, TypeError, ValueError):
        raise RuntimeError("invalid storage download grant") from None
    require(url.scheme == "https" and (url.hostname or "").endswith(suffix),
            "the attachment or file index used the wrong storage provider")
    if named is None:
        return
    name, digest, size = named
    leaf = unquote(url.path.rsplit("/", 1)[-1])
    require((obj["blob_id"], obj["bytes"]) == (digest, size) and re.fullmatch("[0-9a-f]{64}", leaf)
            and leaf != digest and name in (None, leaf), "B2 changed the signed upload or private file name")
    try:
        data = store_download(answer["url"], answer.get("headers"), "encrypted attachment")
    except Exception:  # noqa: BLE001 never include a signed URL in an error
        raise RuntimeError("could not download the referenced storage object") from None
    require(len(data) == size and hashlib.sha256(data).hexdigest() == digest,
            "the encrypted bytes stored in B2 differ from the original upload")
    if cache is not None:
        fd = os.open(leaf, os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_WRONLY, 0o600, dir_fd=cache)
        with os.fdopen(fd, "wb") as dest:
            dest.write(data)
    return leaf, digest, size


def cache_downloads(relay, device, named, files):
    # Linked originals normally leave no persistent encrypted copy. Keep exactly
    # these two authenticated downloads in this disposable writer's private store.
    parent = device.log_dir()
    node = device.node
    require(node.owner["generated_data_only"] and node.owner["pid"] == os.getpid()
            and node.root.resolve() == node.root and node.root.stat().st_uid == os.geteuid()
            and node.root.stat().st_ino == node.owner["inode"]
            and json.loads((node.root / "owner.json").read_text()) == node.owner
            and parent.resolve() == node.root / "home" / "log-sync" / device.database,
            "attachment cache must belong to the disposable writer")
    folder = parent / "file-blobs"
    folder.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(folder, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        meta = os.fstat(fd)
        require(meta.st_uid == os.geteuid() and meta.st_mode & 0o7777 == 0o700 and not os.listdir(fd),
                "expected an empty private attachment cache")
        paths = {}
        for obj in files:
            if obj["path"].startswith("attachments/data/"):
                expected = named if obj["blob_id"] == named[1] else (None, obj["blob_id"], obj["bytes"])
                leaf, digest, _ = verify_storage(relay, device, obj, ".backblazeb2.com", expected, fd)
                paths[digest] = folder / leaf
        require(len(paths) == 2 and named[1] in paths, "expected the two current DEV attachments")
        return paths
    finally:
        os.close(fd)


def intact(paths):
    return all(not path.is_symlink() and path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == digest
               for digest, path in paths.items())


def verify_local_retirement(relay, a, device, named, links, out, state):
    """A is the original uploader. B takes the next snapshot while A is offline."""
    files = last_record(a)["manifest"]["files"]
    device.start()
    process = device.node.process
    wait("B's records before deletion", lambda: receiver_metadata(device, process, [RETURNING])
         and device.snapshot() == state and device.synced_up())
    paths = cache_downloads(relay, device, named, files)
    offline = cache_downloads(relay, a, named, files)
    a.stop()
    photo = out.resolve() / "photo.ppm"
    originals = [(photo, photo.read_bytes()), *links.values()]
    log = device.out / "node.log"
    offset = log.stat().st_size
    removal = delete(ALPHA, "one")
    expected = dict(state)
    del expected[(ALPHA, removal["key"]["hash"])]
    device.change([removal])
    wait("the deletion to reach the relay", device.synced_up)
    require(intact(paths) and device.snapshot() == expected, "unexpected change before snapshot coverage")
    device.snapshot_now()
    sweep_now(device)
    old = paths.pop(named[1])
    live, keep = next(iter(paths.items()))
    require(not os.path.lexists(old) and not keep.is_symlink() and hashlib.sha256(keep.read_bytes()).hexdigest() == live,
            "the node did not remove only the obsolete encrypted copy")
    with log.open("rb") as stream:
        stream.seek(offset)
        require(b"category=confirmed:local_retirement" in stream.read(),
                "no local removal observed while the relay still listed the file")
    require(all(not source.is_symlink() and source.read_bytes() == data for source, data in originals),
            "local cleanup changed an original")
    objects = list_blobs(relay, device, node_hex(device))
    require(named[1] not in objects and objects.get(live) == keep.stat().st_size,
            "independent cloud cleanup did not preserve exactly the expected attachment")
    print("   LastDB removed the old local copy while still listed and kept the live copy and all originals.",
          flush=True)
    device.stop()
    require(intact(offline), "the offline node lost an encrypted copy before reconnecting")
    offset = (a.out / "node.log").stat().st_size
    a.start()
    process = a.node.process
    old = offline.pop(named[1])

    def caught_up():
        if os.path.lexists(old) or not receiver_metadata(a, process, [RETURNING]):
            return False
        return a.snapshot() == expected

    wait("A to remove the obsolete copy on catch-up after cloud cleanup", caught_up, seconds=300)
    require(intact(offline) and all(not source.is_symlink() and source.read_bytes() == data
                                   for source, data in originals), "catch-up changed a live file or an original")
    with (a.out / "node.log").open("rb") as stream:
        stream.seek(offset)
        require(b"category=confirmed:local_catchup" in stream.read(), "no catch-up removal by A")
    print("   A reconnected after cloud cleanup, removed only its stale copy and kept all originals.", flush=True)
