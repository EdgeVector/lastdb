"""Publish a signed snapshot, trim, then restore a linked photo on demand.

A writes and replaces snapshots on the reference relay or LastDB Cloud DEV.
B uses the normal release build. Only the proof build publishes a future layout
and lets C exercise the rollback refusal before catching up.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from personal_proof_nodes import (  # noqa: E402
    ALPHA, BETA, ENVELOPE_OVERHEAD, DeployedRelay, Device, Relay, converged, create, expect, wait)
from pause_resume_relay import audit, keep_reading, sweep, watch  # noqa: E402
from personal_proof_deployed_trim import node_hex  # noqa: E402
from personal_proof_blobs import list_blobs  # noqa: E402
from personal_proof_segments import store_download  # noqa: E402
from personal_proof_snapshot import last_record  # noqa: E402
from personal_proof_trim import relay_post  # noqa: E402
import v1_records as v1  # noqa: E402
from personal_proof_reconcile import read_stream  # noqa: E402
from personal_proof_read import snapshot_visible  # noqa: E402
from personal_proof_status import snapshot_object, sweep_now  # noqa: E402
from harness import parse_accepted_home, read_home_marker  # noqa: E402
from record_runs import require  # noqa: E402
from personal_snapshot_attachments import after_repair, enroll_with_link, missing, recover_original  # noqa: E402

LATER_LAYOUT = "proof-snapshot-layout"
KNOWN_SNAPSHOT = "proof-known-snapshot"
ROLLBACK = "the snapshot would move this database back"


def ask(device, name, text=""):
    folder = device.log_dir()
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(text)


def floors(args, relay):
    """The floor each watched stream's read followed. A trim moves it forward."""
    return {one["stream"]: one["floor"] for one in audit(args, relay)["streams"]}


def snapshot_seqs(args, relay):
    """Snapshot seqs the audit read. A seq at or below its stream's floor is absent."""
    return sorted(one["seq"] for one in audit(args, relay)["snapshots"])


def publish(args, relay, a, state, key):
    a.write([create(ALPHA, key, "published")])
    expect(state, ALPHA, key, "published")
    wait("A to upload", a.synced_up)
    seq = a.snapshot_now()["seq"]

    def held():
        found = audit(args, relay)
        return snapshot_visible(found["streams"], [one["seq"] for one in found["snapshots"]], seq)

    seen = wait(f"the relay to hold snapshot {seq}", held)
    require(seen, f"the relay holds no snapshot entry {seq}")
    return seq


def refused_restore(device, phrase):
    """A restore into a fresh home that must fail. Returns what it said."""
    done = subprocess.run([str(device.cli), *device.restore_arguments()], input=phrase, capture_output=True,
                          text=True, timeout=1800, check=False, env=device.cli_env())
    said = (done.stdout + done.stderr).strip()
    require(done.returncode != 0, f"{device.name}: the restore succeeded: {said[-600:]}")
    return said


def catch_up_of(device):
    sync = device.sync_status()
    return ((sync.get("databases") or {}).get(device.database) or {}).get("catch_up") if isinstance(sync, dict) else None


def no_copy(device, index=None):
    """A linked write and an unopened restore both have an empty native file store."""
    staged = device.log_dir() / "file-blobs"
    require(not staged.is_symlink() and (not staged.exists() or not any(staged.iterdir())),
            "a linked photo was copied to the encrypted upload cache")
    cas = device.store_dir() / "blobs"
    runs = cas / "runs"
    require(not cas.is_symlink() and runs.is_dir() and not runs.is_symlink() and not any(runs.iterdir()),
            "the native file store contains attachment bytes")
    if index:
        path = cas / "attachment-index-v2"
        require(path.is_file() and not path.is_symlink() and path.stat().st_size == index["bytes"]
                and hashlib.sha256(path.read_bytes()).hexdigest() == index["blob_id"],
                "the installed encrypted index differs from the signed snapshot")


def read_photo(device, **options):
    rows = v1.read_items(device.node, [v1.point(ALPHA, create(ALPHA, "one", "one")["key"], **options)])[0]["records"]
    require(len(rows) == 1 and rows[0].get("file"), "the linked photo is missing")
    return rows[0]["file"]


def gets(device):
    path = device.out / f"attachment.{device.node.process.pid}.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines() if line] if path.exists() else []
    require(not any(row.get("truncated") for row in rows), "attachment request metrics incomplete")
    return sum(row["route"].endswith("/blob/get") for row in rows)


def export_photo(device, original):
    folder = (device.out / "export").resolve()
    folder.mkdir(mode=0o700)
    path = folder / hashlib.sha256(original).hexdigest()
    before = gets(device)
    photo = read_photo(device, file=True, file_dir=str(folder))
    require(photo["path"] == photo["local"] == str(path) and not path.is_symlink() and path.read_bytes() == original,
            "explicit request did not export the original photo")
    after, held = gets(device), path.stat()
    require(after > before, "first open did not ask the relay for the photo")
    again = read_photo(device, file=True, file_dir=str(folder))
    require(again == photo and gets(device) == after and path.stat().st_ino == held.st_ino
            and path.stat().st_mtime_ns == held.st_mtime_ns and path.read_bytes() == original,
            "repeat open did not reuse the local export")


def upload_photo(relay, a, state, out):
    original = b"P6\n48 32\n255\n" + os.urandom(48 * 32 * 3)
    source = out.resolve() / "photo.ppm"
    with source.open("xb") as photo_file:
        photo_file.write(original)
    one = create(ALPHA, "one", "one")
    one["file"] = {"path": str(source), "name": source.name, "media_type": "image/x-portable-pixmap"}
    a.write([one, create(ALPHA, "two", "two"), create(BETA, "three", "three")])
    for schema, key in ((ALPHA, "one"), (ALPHA, "two"), (BETA, "three")):
        expect(state, schema, key, key)
    wait("A to upload the attachment before the snapshot", a.synced_up)
    before = gets(a)
    photo = read_photo(a, file=True)
    require(photo["path"] == photo["local"] == str(source) and source.read_bytes() == original and gets(a) == before,
            "writer no longer reads the linked original")
    no_copy(a)
    refs = a.log_dir() / "attachment-versions"
    require(refs.is_dir() and not refs.is_symlink() and len(list(refs.iterdir())) == 1,
            "expected one confirmed private file reference")
    node = node_hex(a)
    _, entries, _, _ = read_stream(relay, a, a.database, node, a.device_id(), a.spool_state()["acked"])
    ids = [e["file"]["blob_id"] for e in entries if e.get("file")]
    size = len(original) + ENVELOPE_OVERHEAD
    require(len(ids) == 1 and list_blobs(relay, a, node).get(ids[0]) == size, "missing signed photo upload")
    changed = original[:-1] + bytes([original[-1] ^ 1])
    source.write_bytes(changed)
    export_photo(a, original)
    require(source.read_bytes() == changed, "recovery overwrote the changed original")
    no_copy(a)
    return original, (None, ids[0], size)


def verify_storage(relay, device, obj, suffix, named=None):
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
    return leaf, digest, size


def verify_attachment(relay, a, b, original, named):
    manifest = last_record(a)["manifest"]
    files = manifest["files"]
    require(manifest["version"] == 2 and not any(f["path"].startswith("blobs/") for f in files),
            "snapshot contains a native attachment store")
    data = [f for f in files if f["path"].startswith("attachments/data/")]
    index = [f for f in files if f["path"] == "attachments/index"]
    require(len(data) == len(index) == 1 and (data[0]["blob_id"], data[0]["bytes"]) == named[1:],
            "snapshot failed to reuse the file uploaded with the mutation")
    if relay.deployed:
        named = verify_storage(relay, a, data[0], ".backblazeb2.com", named)
        verify_storage(relay, a, index[0], ".r2.cloudflarestorage.com")
    no_copy(b, index[0])
    before = gets(b)
    photo = read_photo(b)
    require(photo["local"] is None and "path" not in photo and photo["size"] == len(original)
            and gets(b) == before, "metadata read fetched or materialized a photo")
    no_copy(b, index[0])
    export_photo(b, original)
    no_copy(b, index[0])
    print("   The original attachment survived cleanup and restored byte for byte"
          + (" (B2 file, R2 index)" if relay.deployed else ""), flush=True)
    return named


def verify_replacements(relay, device, old, named):
    held = list_blobs(relay, device, node_hex(device))
    current = snapshot_object(device)["manifest_blob_id"]
    require(current in held and not old.intersection(held), "incorrect manifest retained after cleanup")
    files = last_record(device)["manifest"]["files"]
    for item in files:
        require(held.get(item["blob_id"]) == item["bytes"], "cleanup removed a current snapshot file")
    data = [f for f in files if f["path"].startswith("attachments/data/")]
    require(len(data) == 1 and (data[0]["blob_id"], data[0]["bytes"]) == named[1:],
            "the replacement snapshot lost the original attachment")
    no_copy(device)
    if relay.deployed:
        verify_storage(relay, device, data[0], ".backblazeb2.com", named)
    require(not any(device.log_dir().glob("snapshot-pending-v1-*")), "completed snapshot left retry state")
    require(not any(device.store_dir().glob(".snapshot-files-*")), "completed snapshot left staged files")
    print("   Verified all previous manifests retired and every current file retained", flush=True)


def prove(args, relay, out, devices):
    report, state = {}, {}
    proof = SimpleNamespace(daemon=args.proof_daemon, cli=args.cli, revision=args.revision)
    normal = SimpleNamespace(daemon=args.daemon, cli=args.cli, revision=args.revision)
    a = Device("device-a", proof, out, relay)
    b = Device("device-b", normal, out, relay)
    c = Device("device-c", proof, out, relay)
    devices.extend((a, b, c))
    for device in devices:
        device.node.environment["LASTDB_RELAY_HTTP_METRICS_FILE"] = str((device.out / "attachment").resolve())
        if not relay.deployed:
            device.node.environment["LASTDB_NAMED_FILES_LOCAL"] = "1"
    phrase = a.init()
    source, held = enroll_with_link(a, state, out)
    watch(relay, a.database, [(a, node_hex(a))])
    with keep_reading(relay, [a.snapshot]):
        initial = snapshot_object(a)["manifest_blob_id"]
        original, named = upload_photo(relay, a, state, out)
        first = publish(args, relay, a, state, "published-1")
        older = {initial, snapshot_object(a)["manifest_blob_id"]}
        report["publish"] = {"seq": first, "relay_snapshots": snapshot_seqs(args, relay)}
        print(f"1. A wrote {len(state)} records and published snapshot {first}; the relay holds the snapshot "
              f"entry {first}", flush=True)

        # 2. Trim.
        swept = sweep_now(a)
        trimmed = wait("the relay to trim A's stream", lambda: floors(args, relay).get(a.device_id()) or None)
        report["trim"] = {"floor_of_a": trimmed, "sweep": swept}
        print(f"2. A swept: the relay dropped A's stream through entry {trimmed} (its floor), which the "
              f"snapshot covers", flush=True)

        # 3. Restore on a second device.
        restored = b.restore(phrase)
        require(restored["database"] == a.database, "fresh restore returned a different database")
        b.database = restored["database"]
        no_copy(b, next(f for f in last_record(a)["manifest"]["files"] if f["path"] == "attachments/index"))
        b.start()
        require(b.database == a.database, "B has another database than A")
        with keep_reading(relay, [b.snapshot]):
            wait("B to hold what A wrote", lambda: converged((a, b), state))
        require(missing(b), "the restored record did not retain the missing attachment")
        named = verify_attachment(relay, a, b, original, named)
        report["attachment"] = {"original_upload_reused": True, "restored_bytes": len(original),
                                "storage_checked": relay.deployed, "lazy_export_reused": True}
        layout_a, layout_b = (a.store_dir() / "layout").read_bytes(), (b.store_dir() / "layout").read_bytes()
        require(layout_a == layout_b, f"B's layout marker {layout_b!r} is not A's {layout_a!r}")
        accepted = subprocess.run([args.daemon, "--accepted-home-format"], capture_output=True, check=True).stdout
        home_format = (b.store_dir() / "home-format").read_bytes()
        marker = read_home_marker(home_format)
        published = parse_accepted_home(accepted)
        require(
            marker is not None and published is not None and published[0] == marker[0],
            f"B's home format file {home_format!r} is not written by its build ({accepted!r})",
        )
        snap = restored.get("snapshot") or {}
        report["restore"] = {"records": len(state), "snapshot": snap, "layout": layout_b.decode(),
                             "home_format": home_format.decode()}
        b.stop()
        print(f"3. B (normal build) restored from the phrase on a fresh home and equals A ({len(state)} records); "
              f"B's layout marker {layout_b.decode().strip()!r} is A's, and its home format file "
              f"{home_format.decode().strip()!r} is its own build's", flush=True)

        # 4. A snapshot of a newer layout needs a newer LastDB.
        ask(a, LATER_LAYOUT)
        later = publish(args, relay, a, state, "published-later-layout")
        older.add(snapshot_object(a)["manifest_blob_id"])
        (a.log_dir() / LATER_LAYOUT).unlink(missing_ok=True)
        fresh = Device("device-fresh", normal, out, relay)
        devices.append(fresh)
        said = refused_restore(fresh, phrase)
        require("needs a newer LastDB" in said and "layout" in said,
                f"the refusal of a snapshot of a newer layout says: {said[-600:]}")
        require(not (fresh.node.home / "databases").exists()
                or not any((fresh.node.home / "databases").glob("*/data/records")),
                "the refused restore installed store files")
        line = next((one for one in said.splitlines() if "needs a newer LastDB" in one), said[-300:])
        report["needs_newer"] = {"seq": later, "refusal": line}
        print(f"4. A published snapshot {later} naming a later layout marker; a fresh device of the normal build "
              f"refused to restore it and installed nothing: {line}", flush=True)
        ordinary = publish(args, relay, a, state, "published-again")
        older.add(snapshot_object(a)["manifest_blob_id"])
        report["needs_newer"]["next_seq"] = ordinary

        rollback(args, relay, a, c, state, report, phrase, older, named)
        no_copy(c)
        recover_original(a, c, source, held, gets)
        after_repair(relay, a, c, source, held, named, verify_storage)
        report["attachment"]["missing_notice_repaired"] = True
    print("Linked photo proof passed with lazy restore and local export reuse", flush=True)
    return report


def rollback(args, relay, a, c, state, report, phrase, older, named):
    # 5. Rollback.
    c.restore(phrase)
    c.start()
    with keep_reading(relay, [c.snapshot]):
        wait("C to hold what A wrote", lambda: converged((a, c), state))
    held_by_c = dict(state)
    c.stop()
    floor_before = floors(args, relay).get(a.device_id(), 0)
    a.write([create(BETA, "while-c-away", "later")])
    expect(state, BETA, "while-c-away", "later")
    newest = publish(args, relay, a, state, "published-while-c-away")
    sweep_now(a)
    verify_replacements(relay, a, older, named)
    report["attachment"]["encrypted_file_verified_through_replacement"] = relay.deployed
    wait("the relay to trim past C's position", lambda: floors(args, relay).get(a.device_id(), 0) > floor_before or None)
    claimed = newest + 1000
    ask(c, KNOWN_SNAPSHOT, str(claimed))
    c.start()
    with keep_reading(relay, [c.snapshot]):
        refused = wait("C to refuse the snapshot", lambda: (lambda up: up if up and ROLLBACK in json.dumps(up) else None)(catch_up_of(c)))
        time.sleep(10)
        require(c.snapshot() == held_by_c, "C replaced its store with the snapshot it refused")
    cause = refused.get("cause") or json.dumps(refused)
    report["rollback"] = {"relay_seq": newest, "device_holds": claimed, "catch_up": refused}
    print(f"5. C was behind and acts as a device that holds snapshot {claimed}; the relay's newest is "
          f"{newest}. C refused it, kept its store and says: {cause}", flush=True)
    (c.log_dir() / KNOWN_SNAPSHOT).unlink(missing_ok=True)
    c.stop()
    c.start()
    with keep_reading(relay, [c.snapshot]):
        wait("C to catch up and equal A", lambda: converged((a, c), state))
        wait("C's catch-up mark to go", lambda: not (c.log_dir() / "restore-pending").is_file())
    report["rollback"]["caught_up_records"] = len(state)
    print(f"   Without the file, C's next start caught up from snapshot {newest} and equals A "
          f"({len(state)} records)", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "proof-daemon", "entry-audit", "revision"):
        parser.add_argument(f"--{name}", required=True)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--relay-bin", help="run a reference_relay of this binary")
    where.add_argument("--relay-url", help="use the relay at this origin (LastDB Cloud DEV) through its routes only")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("this product operation requires an isolated CI runner")
    args.output.mkdir(parents=True, exist_ok=True)
    relay = DeployedRelay(args.relay_url) if args.relay_url else Relay(Path(args.relay_bin), args.output)
    if not relay.deployed:
        relay.start()
    devices = []
    try:
        report = prove(args, relay, args.output, devices)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
        where = f"the relay at {relay.url}, read through its routes" if relay.deployed else "a reference relay"
        print(f"Snapshot backup and restore proof passed (against {where})", flush=True)
        if relay.deployed:
            sweep(devices[0])
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        print(f"FAILED: {error}", file=sys.stderr)
        raise SystemExit(1) from error
    finally:
        for device in devices:
            try:
                device.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{device.name}: cleanup failed: {error}", file=sys.stderr)
        if not relay.deployed:
            relay.stop()


if __name__ == "__main__":
    main()
