"""Backup and restore: a snapshot is published, the relay is trimmed, and a second device restores from it.

A snapshot is the store files of one database, uploaded byte for byte and named by one signed `log.snapshot`
entry. The proof runs real nodes of two builds of this revision. The proof build has the cargo feature
`proof-future-label` and is used only where a part needs what no release does
(`lastdb_node/src/log_sync/proof_future.rs`); the normal build is the one a release ships.

1. Publish. A (proof build) makes a database and writes records, then publishes a snapshot. The relay holds
   the snapshot entry.
2. Trim. A sweeps: the relay drops the entries of A's stream that the snapshot covers (the floor of A's
   stream is above 0).
3. Restore. B (normal build) restores from the recovery phrase on a fresh home and equals A. The layout
   marker of B's store is byte for byte A's; the home format file of B's store is the one B's build writes
   (a snapshot holds none).
4. Needs a newer LastDB. A publishes a snapshot that names a `layout` marker of the next layout number, as a
   snapshot of a newer LastDB would. A fresh device of the normal build refuses to restore it, installs
   nothing, and says that it needs a newer LastDB. A then publishes an ordinary snapshot again.
5. Rollback. C (proof build) restores and stops. A writes, publishes and sweeps, so C is behind what the
   relay kept. C is set to act as a device that already holds a newer snapshot than the relay serves
   (the file `proof-known-snapshot`; a relay that works never serves an older snapshot, so nothing else
   reaches this refusal). C starts: it refuses the snapshot, says why in `catch_up` of `/api/status`, and
   serves the store it has. Without the file, C's next start catches up and C equals A.

With `--relay-url` the proof runs against a relay this script does not start (LastDB Cloud DEV, from
lastdb-infra), read through its routes only; at the end A snapshots and sweeps, so the relay keeps only the
newest snapshot. With `--relay-bin` it runs a reference relay.

This script starts programs, calls commands and compares what they print and the files they wrote. It reads
and writes no format bytes and holds no definition of the format.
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
    ALPHA, BETA, ENVELOPE_OVERHEAD, FIELDS, SCHEMAS, DeployedRelay, Device, Relay, converged, create, expect, wait)
from pause_resume_relay import audit, keep_reading, sweep, watch  # noqa: E402
from personal_proof_deployed_trim import node_hex  # noqa: E402
from personal_proof_blobs import list_blobs  # noqa: E402
from personal_proof_segments import store_download  # noqa: E402
from personal_proof_snapshot import last_record  # noqa: E402
from personal_proof_trim import relay_post  # noqa: E402
import v1_records as v1  # noqa: E402
from personal_proof_read import snapshot_visible  # noqa: E402
from personal_proof_status import snapshot_object, sweep_now  # noqa: E402
from harness import parse_accepted_home, read_home_marker  # noqa: E402
from record_runs import definition, require, system_seed  # noqa: E402
from shared_proof_relay import enroll_publisher  # noqa: E402

LATER_LAYOUT = "proof-snapshot-layout"
KNOWN_SNAPSHOT = "proof-known-snapshot"
ROLLBACK = "the snapshot would move this database back"


def pending(device):
    """The catch-up mark of the device's database, while a catch-up is not finished."""
    return (device.log_dir() / "restore-pending").is_file()


def ask(device, name, text=""):
    folder = device.log_dir()
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(text)


def unask(device, name):
    (device.log_dir() / name).unlink(missing_ok=True)


def floors(args, relay):
    """The floor each watched stream's read followed. A trim moves it forward."""
    return {one["stream"]: one["floor"] for one in audit(args, relay)["streams"]}


def snapshot_seqs(args, relay):
    """Snapshot seqs the audit read. A seq at or below its stream's floor is absent."""
    return sorted(one["seq"] for one in audit(args, relay)["snapshots"])


def publish(args, relay, a, state, key):
    """A writes one record and publishes a snapshot. Returns its sequence number on the snapshot stream.

    The wait ends when that seq is among the snapshot entries the audit read. If the snapshot stream's
    floor has already moved to that seq or past it, the entry was trimmed and the wait fails at once.
    """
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


def encrypted_file(home, database, size):
    """This fresh database has just one attachment. Keep its name and hash out of the report."""
    folder = home / "log-sync" / database / "file-blobs"
    try:
        require(folder.is_dir() and not folder.is_symlink(), "missing encrypted attachment folder")
        files = list(folder.iterdir())
        require(len(files) == 1, "expected one encrypted attachment")
        path = files[0]
        require(re.fullmatch("[0-9a-f]{64}", path.name) and not path.is_symlink() and path.is_file()
                and path.stat().st_size == size, "invalid encrypted attachment name or length")
        return path.name, hashlib.sha256(path.read_bytes()).hexdigest(), size
    except OSError:
        raise RuntimeError("could not read the encrypted attachment") from None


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
    require((obj["blob_id"], obj["bytes"]) == (digest, size) and unquote(url.path.rsplit("/", 1)[-1]) == name,
            "the B2 object does not match the original encrypted filename and digest")
    try:
        data = store_download(answer["url"], answer.get("headers"), "encrypted attachment")
    except Exception:  # noqa: BLE001 never include a signed URL in an error
        raise RuntimeError("could not download the referenced storage object") from None
    require(len(data) == size and hashlib.sha256(data).hexdigest() == digest,
            "the encrypted bytes stored in B2 differ from the original upload")


def verify_attachment(relay, a, b, before, original, out, named):
    """Check the real upload, reference, storage destination and restored file after trim."""
    manifest = last_record(a)["manifest"]
    files = manifest["files"]
    require(manifest["version"] == 2 and not any(f["path"].startswith("blobs/") for f in files),
            "snapshot contains a native attachment store")
    data = [f for f in files if f["path"].startswith("attachments/data/")]
    index = [f for f in files if f["path"] == "attachments/index"]
    require(len(data) == len(index) == 1 and before.get(data[0]["blob_id"]) == data[0]["bytes"],
            "snapshot failed to reuse the file uploaded with the mutation")
    if relay.deployed:
        verify_storage(relay, a, data[0], ".backblazeb2.com", named)
        verify_storage(relay, a, index[0], ".r2.cloudflarestorage.com")
    folder = out / "restored-attachment"
    folder.mkdir(mode=0o700)
    item = v1.point(ALPHA, create(ALPHA, "one", "one")["key"], file=True)
    item["file_dir"] = str(folder)
    rows = v1.read_items(b.node, [item])[0]["records"]
    require(len(rows) == 1 and Path(rows[0]["file"]["path"]).read_bytes() == original,
            "restored attachment differs from the original")
    print("   The original attachment survived cleanup and restored byte for byte"
          + (" (B2 file, R2 index)" if relay.deployed else ""), flush=True)
    return {"original_upload_reused": True, "restored_bytes": len(original), "storage_checked": relay.deployed}


def verify_replacements(relay, device, old, named):
    """After successive published snapshots, read the actual remote inventory again."""
    held = list_blobs(relay, device, node_hex(device))
    current = snapshot_object(device)["manifest_blob_id"]
    require(current in held and not old.intersection(held), "incorrect manifest retained after cleanup")
    files = last_record(device)["manifest"]["files"]
    for item in files:
        require(held.get(item["blob_id"]) == item["bytes"], "cleanup removed a current snapshot file")
    if relay.deployed:
        data = [f for f in files if f["path"].startswith("attachments/data/")]
        require(len(data) == 1, "the replacement snapshot lost the original attachment")
        require(encrypted_file(device.node.home, device.database, named[2]) == named,
                "the writer lost its encrypted attachment during snapshot replacement")
        verify_storage(relay, device, data[0], ".backblazeb2.com", named)
        print("   Writer, B2 and fresh restore matched by encrypted filename and SHA-256 through replacement", flush=True)
    require(not any(device.log_dir().glob("snapshot-pending-v1-*")), "completed snapshot left retry state")
    require(not any(device.store_dir().glob(".snapshot-files-*")), "completed snapshot left staged files")
    print("   Verified all three previous manifests retired and every current file retained", flush=True)


def prove(args, relay, out):
    report, state = {}, {}
    proof = SimpleNamespace(daemon=args.proof_daemon, cli=args.cli, revision=args.revision)
    normal = SimpleNamespace(daemon=args.daemon, cli=args.cli, revision=args.revision)
    a = Device("device-a", proof, out, relay)
    b = Device("device-b", normal, out, relay)
    c = Device("device-c", proof, out, relay)
    devices = [a, b, c]
    if not relay.deployed:
        for device in devices:
            device.node.environment["LASTDB_NAMED_FILES_LOCAL"] = "1"
    phrase = a.init()
    a.start()
    enroll_publisher(a)
    watch(relay, a.database, [(a, node_hex(a))])
    with keep_reading(relay, [a.snapshot]):
        for schema in SCHEMAS:
            system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Snapshot proof "))
        original = os.urandom(4096)
        source = out / "attachment.bin"
        source.write_bytes(original)
        one = create(ALPHA, "one", "one")
        one["file"] = {"path": str(source.resolve()), "name": source.name, "media_type": "application/octet-stream"}
        a.write([one, create(ALPHA, "two", "two"), create(BETA, "three", "three")])
        for schema, key, value in ((ALPHA, "one", "one"), (ALPHA, "two", "two"), (BETA, "three", "three")):
            expect(state, schema, key, value)

        # 1. Publish.
        # Only the hosted DEV job uses a deployed relay here. Let the uploader
        # confirm the write before reading the private file and relay inventory.
        wait("A to upload the attachment before the snapshot", a.synced_up)
        size = len(original) + ENVELOPE_OVERHEAD
        named = encrypted_file(a.node.home, a.database, size)
        before = list_blobs(relay, a, node_hex(a))
        first = publish(args, relay, a, state, "published-1")
        older = {snapshot_object(a)["manifest_blob_id"]}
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
        if relay.deployed:
            require(restored["database"] == a.database and encrypted_file(b.node.home, a.database, size) == named,
                    "fresh restore changed the encrypted filename or bytes")
        b.start()
        require(b.database == a.database, "B has another database than A")
        with keep_reading(relay, [b.snapshot]):
            wait("B to hold what A wrote", lambda: converged((a, b), state))
        report["attachment"] = verify_attachment(relay, a, b, before, original, out, named)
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
        unask(a, LATER_LAYOUT)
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
        unask(c, KNOWN_SNAPSHOT)
        c.stop()
        c.start()
        with keep_reading(relay, [c.snapshot]):
            wait("C to catch up and equal A", lambda: converged((a, c), state))
            wait("C's catch-up mark to go", lambda: not pending(c))
        report["rollback"]["caught_up_records"] = len(state)
        print(f"   Without the file, C's next start caught up from snapshot {newest} and equals A "
              f"({len(state)} records)", flush=True)
    return report, devices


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
        report, devices = prove(args, relay, args.output)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
        where = f"the relay at {relay.url}, read through its routes" if relay.deployed else "a reference relay"
        print(f"Snapshot backup and restore proof passed (against {where})", flush=True)
        if relay.deployed:
            sweep(devices[0])
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        print(f"FAILED: {error}", file=sys.stderr)
        for device in devices:
            print(f"{device.name}:", file=sys.stderr)
            print("\n".join(device.entries()), file=sys.stderr)
            print("\n".join(device.warnings()), file=sys.stderr)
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
