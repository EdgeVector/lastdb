#!/usr/bin/env python3
"""Prove native 16 MiB record-file chunking behind LASTDB_FILE_CHUNKS (synthetic data only).

Flag off and on: attach and open single-blob files. Flag on: attach, sync, snapshot,
restore and open a 50 MiB file. Interrupt and corrupt downloads, then replace and
delete chunked files: the other device opens the new file and drops the deleted one.

Requires CI-built `lastdb` / `lastdbd` and the reference relay binary.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import threading
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import Device, Relay, wait  # noqa: E402
from record_runs import definition, require, system_seed  # noqa: E402
import v1_records as v1  # noqa: E402

MEBI = 1024 * 1024
CHUNK_BYTES = 16 * MEBI
CHUNKED_BYTES = 50 * MEBI
LEGACY_BYTES = 1 * MEBI
OVERHEAD = 29
MEMORY_CEILING = 512 * MEBI
SCHEMA = "FileChunksProof"
FIELDS = ["id", "note"]


def fill_file(path: Path, nbytes: int, seed: bytes) -> str:
    digest = hashlib.sha256()
    with path.open("wb") as out:
        for index, offset in enumerate(range(0, nbytes, 65536)):
            # Different blocks make reordered or duplicated chunks detectable.
            unit = hashlib.sha256(seed + index.to_bytes(8, "big")).digest()
            chunk = (unit * 2048)[: min(65536, nbytes - offset)]
            out.write(chunk)
            digest.update(chunk)
    return digest.hexdigest()


def body(key: str, note: str):
    return {"id": key, "note": note}


def file_input(path: Path, name: str):
    return {"path": str(path), "name": name, "media_type": "application/octet-stream"}


def attach(device: Device, key: str, path: Path, name: str, note: str):
    device.write(
        [v1.create_item(SCHEMA, {"hash": key}, body(key, note), file=file_input(path, name))]
    )


def record(device: Device, key: str):
    return v1.read_items(device.node, [v1.point(SCHEMA, {"hash": key})])[0]["records"]


def open_digest(device: Device, key: str, directory: Path) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    item = v1.point(SCHEMA, {"hash": key}, file=True)
    item["file_dir"] = str(directory)
    rows = v1.read_items(device.node, [item])[0]["records"]
    require(rows and rows[0].get("file") and rows[0]["file"].get("path"), f"{device.name}: no file for {key}")
    digest = hashlib.sha256()
    with Path(rows[0]["file"]["path"]).open("rb") as source:
        for block in iter(lambda: source.read(65536), b""):
            digest.update(block)
    return digest.hexdigest()


def expect_open(device: Device, key: str, expected: str, label: str):
    directory = device.out / f"open-{label}"
    try:
        actual = open_digest(device, key, directory)
    except Exception as error:  # noqa: BLE001
        raise RuntimeError(f"{device.name} open of {key} failed ({label}): {error}; sync={device.sync_status()}") from error
    require(actual == expected, f"{device.name} open SHA-256 differs for {key} ({label})")


def expect_failed_open(device: Device, key: str, label: str):
    directory = device.out / f"open-{label}"
    try:
        open_digest(device, key, directory)
    except Exception:  # noqa: BLE001
        published = [p for p in directory.iterdir()] if directory.exists() else []
        require(not published, f"{device.name} published an incomplete or corrupt file ({label})")
        return
    raise RuntimeError(f"{device.name} opened an unavailable or corrupt file ({label})")


def blobs(relay: Relay) -> dict[str, int]:
    return {p.name: p.stat().st_size for p in (relay.data / "blobs").iterdir() if p.is_file()}


def new_chunks(relay: Relay, before, sizes: list[int]) -> dict[str, int]:
    """The sealed chunks of `sizes` file bytes that the relay holds and did not hold `before`."""
    sealed = [size + OVERHEAD for size in sizes]
    found = {name: size for name, size in blobs(relay).items() if name not in before and size in sealed}
    require(sorted(found.values()) == sorted(sealed), f"the relay does not hold the chunks {sealed}: {found}")
    return found


def publish(device: Device):
    # B writes no record of its own here, so it has no upload to wait for.
    if device.name == "A":
        wait("A to upload", device.synced_up, seconds=600)
    report = device.snapshot_now()
    require(report.get("seq", 0) > 0, f"{device.name} snapshot did not report a seq: {report}")
    return report


def retained(relay: Relay, chunks: dict[str, int], label: str):
    held = blobs(relay)
    missing = [digest for digest, size in chunks.items() if held.get(digest) != size]
    require(not missing, f"{label}: relay lost {len(missing)} referenced blobs")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--revision", default="file-chunks-proof")
    return parser.parse_args()


def check_interrupted_and_corrupt(root: Path, relay: Relay, b: Device, initial, big_sha):
    # Interrupt the restored device's download at the final chunk, then resume.
    tail = next(d for d, n in initial.items() if n == 2 * MEBI + OVERHEAD)
    tail_path = relay.data / "blobs" / tail
    hidden = root / "hidden-tail"
    tail_path.rename(hidden)
    try:
        expect_failed_open(b, "chunked", "interrupted")
        cache = b.log_dir() / "chunk-downloads"
        cached = {p.name for p in cache.glob("*/*") if p.is_file()} if cache.exists() else set()
        expected_cached = set(initial) - {tail}
        require(cached == expected_cached, f"B did not retain verified chunks for resume: {len(cached)}")
    finally:
        hidden.rename(tail_path)
    expect_open(b, "chunked", big_sha, "resumed")
    cache = b.log_dir() / "chunk-downloads"
    require(not cache.exists() or not any(cache.iterdir()), "completed open left its download cache")

    # A corrupt sealed chunk must fail without publishing an export.
    with tail_path.open("r+b") as target:
        first = target.read(1)
        target.seek(0)
        target.write(bytes([first[0] ^ 1]))
    try:
        expect_failed_open(b, "chunked", "corrupt")
    finally:
        with tail_path.open("r+b") as target:
            target.write(first)
    expect_open(b, "chunked", big_sha, "after-corruption")


def check_flag_off_refusal(a: Device, big: Path):
    refused = False
    try:
        attach(a, "too-big", big, "too-big.bin", "nope")
    except Exception as error:  # noqa: BLE001
        refused = True
        text = str(error).lower()
        require(
            "limit" in text or "32" in text or "bytes" in text or "file" in text,
            f"unexpected refusal: {error}",
        )
    require(refused, "flag-off attach of a 50 MiB file should fail")
    require(not record(a, "too-big"), "refused attach created a record")

def check_disabled_again(a: Device, b: Device, legacy_off: Path, legacy_sha: str, off_sha: str):
    # Turn writing off again: legacy files remain readable and writable.
    a.stop()
    a.node.environment.pop("LASTDB_FILE_CHUNKS", None)
    a.start()
    expect_open(a, "legacy", legacy_sha, "disabled-again")
    expect_open(a, "legacy-off", off_sha, "disabled-again")
    expect_open(b, "legacy", legacy_sha, "final")
    expect_open(b, "legacy-off", off_sha, "final")
    attach(a, "legacy-final", legacy_off, "legacy-final.bin", "legacy-final")
    expect_open(a, "legacy-final", off_sha, "final")


def check_replacement_and_deletion(relay, a, b, replacement, replacement_sha, legacy_blobs):
    # A later write reaches B, and B fetches the chunks of the new file.
    before = blobs(relay)
    a.change(
        [
            v1.replace_item(
                SCHEMA,
                {"hash": "chunked"},
                body("chunked", "replaced"),
                file=file_input(replacement, "replacement.bin"),
            )
        ]
    )
    wait("A to upload replacement", a.synced_up, seconds=600)
    wait(
        "B to receive the replacement",
        lambda: b.records(SCHEMA).get("chunked", {}).get("note") == "replaced",
        seconds=300,
    )
    expect_open(b, "chunked", replacement_sha, "incremental")
    expect_open(a, "chunked", replacement_sha, "replacement")

    replaced = new_chunks(relay, before, [CHUNK_BYTES, CHUNK_BYTES, 4 * MEBI])

    # The receiving device publishes a snapshot; the relay keeps every referenced blob.
    publish(b)
    retained(relay, replaced, "snapshot by restored device")
    retained(relay, legacy_blobs, "snapshot by restored device")

    held = record(a, "chunked")
    require(held, "A lost the chunked record before delete")
    a.write([v1.delete_item(SCHEMA, {"hash": "chunked"}, held[0]["revision"])])
    wait("B to drop chunked", lambda: not record(b, "chunked"), seconds=300)
    publish(a)
    retained(relay, legacy_blobs, "snapshot after deletion")


def run(args, root: Path, relay: Relay, a: Device, b: Device):
    big = root / "big.bin"
    legacy_off = root / "legacy-off.bin"
    legacy = root / "legacy.bin"
    replacement = root / "replacement.bin"
    big_sha = fill_file(big, CHUNKED_BYTES, b"chunked-file-proof-v1")
    off_sha = fill_file(legacy_off, LEGACY_BYTES + 1, b"legacy-off-proof-v1")
    legacy_sha = fill_file(legacy, LEGACY_BYTES, b"legacy-file-proof-v1")
    replacement_sha = fill_file(replacement, 36 * MEBI, b"replacement-file-proof-v1")

    # --- flag off: legacy file works; large attach is refused ---
    phrase = a.init()
    a.start()
    system_seed(a.node, definition(SCHEMA, "Hash", FIELDS))
    attach(a, "legacy-off", legacy_off, "legacy-off.bin", "legacy-off")
    expect_open(a, "legacy-off", off_sha, "flag-off")
    check_flag_off_refusal(a, big)
    wait("A to upload flag-off legacy file", a.synced_up, seconds=600)
    off_blobs = {d: n for d, n in blobs(relay).items() if n == LEGACY_BYTES + 1 + OVERHEAD}
    require(len(off_blobs) == 1, f"flag-off legacy file is not one sealed blob: {off_blobs}")
    a.stop()

    # --- flag on: attach, open, sync, snapshot ---
    a.node.environment["LASTDB_FILE_CHUNKS"] = "1"
    a.start()
    baseline_a = current_memory(a)
    expect_open(a, "legacy-off", off_sha, "flag-on")
    before = blobs(relay)
    attach(a, "chunked", big, "video.bin", "chunked-ok")
    attach(a, "legacy", legacy, "photo.bin", "legacy-ok")
    expect_open(a, "chunked", big_sha, "initial")
    expect_open(a, "legacy", legacy_sha, "initial")
    upload_progress = watch_transfer(a, big_sha, "up", "A to upload chunked file")
    on_blobs = {d: n for d, n in blobs(relay).items() if n == LEGACY_BYTES + OVERHEAD}
    require(len(on_blobs) == 1, f"flag-on legacy file is not one sealed blob: {on_blobs}")
    legacy_blobs = {**off_blobs, **on_blobs}

    snap = publish(a)
    initial = new_chunks(relay, before, [CHUNK_BYTES] * 3 + [2 * MEBI])
    retained(relay, legacy_blobs, "first snapshot")

    # B reads existing chunked files with the write flag off.
    b.restore(phrase)
    b.start()
    wait(
        "B to hold chunked and legacy records",
        lambda: all(record(b, key) for key in ("chunked", "legacy", "legacy-off")),
        seconds=300,
    )
    baseline_b = current_memory(b)
    expect_open(b, "legacy-off", off_sha, "restored")
    expect_open(b, "legacy", legacy_sha, "restored")
    download_progress = watch_download(b, "chunked", big_sha)

    check_interrupted_and_corrupt(root, relay, b, initial, big_sha)

    check_replacement_and_deletion(relay, a, b, replacement, replacement_sha, legacy_blobs)

    check_disabled_again(a, b, legacy_off, legacy_sha, off_sha)

    return {
        "chunked_bytes": CHUNKED_BYTES,
        "chunked_sha256": big_sha,
        "initial_chunks": len(initial),
        "legacy_bytes": LEGACY_BYTES,
        "legacy_sha256": legacy_sha,
        "flag": "LASTDB_FILE_CHUNKS",
        "snapshot_seq": snap.get("seq"),
        "baseline_memory_a": baseline_a,
        "baseline_memory_b": baseline_b,
        "peak_memory_b": b.peak_memory_bytes(),
        "memory_ceiling": MEMORY_CEILING,
        "upload_progress_samples": upload_progress,
        "download_progress_samples": download_progress,
    }


def current_memory(device: Device) -> int:
    status = Path(f"/proc/{device.node.process.pid}/status")
    for line in status.read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    raise RuntimeError(f"{device.name}: no VmRSS")


def transfer_rows(device: Device, sha: str):
    reply, _, _ = device.node.call("/app/v6/transfers", {"sha": sha})
    return list(reply.get("transfers") or [])


def watch_transfer(device: Device, sha: str, direction: str, label: str):
    """Busy-poll transfer progress until upload finishes. No fixed sleep for the observation loop."""
    samples = []
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        for row in transfer_rows(device, sha):
            if row.get("direction") == direction and row.get("sha") == sha:
                samples.append(
                    {
                        "bytes_done": row.get("bytes_done"),
                        "bytes_total": row.get("bytes_total"),
                        "chunks_done": row.get("chunks_done"),
                        "chunks_total": row.get("chunks_total"),
                        "state": row.get("state"),
                    }
                )
        if device.synced_up():
            break
        device.wake()
    require(device.synced_up(), f"{label}: upload did not finish; samples={samples!r}")
    distinct = {(s["bytes_done"], s["chunks_done"], s["state"]) for s in samples}
    moved = any(
        (s.get("bytes_done") or 0) > 0
        or (s.get("chunks_done") or 0) > 0
        or s.get("state") in ("complete", "transferring")
        for s in samples
    )
    require(moved and len(distinct) >= 1, f"{label}: no transfer progress for {sha}: {samples!r}")
    require(
        any((s.get("chunks_total") or 0) >= 2 for s in samples)
        or any((s.get("bytes_total") or 0) > CHUNK_BYTES for s in samples),
        f"{label}: progress did not report a multi-chunk transfer: {samples!r}",
    )
    return samples


def watch_download(device: Device, key: str, sha: str):
    """Open a remote chunked file on a worker thread while polling download progress."""
    samples = []
    outcome = {"error": None, "digest": None}
    directory = device.out / "open-progress"

    def open_file():
        try:
            outcome["digest"] = open_digest(device, key, directory)
        except Exception as error:  # noqa: BLE001
            outcome["error"] = error

    worker = threading.Thread(target=open_file, name=f"{device.name}-file-open")
    worker.start()
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and worker.is_alive():
        for row in transfer_rows(device, sha):
            if row.get("direction") == "down" and row.get("sha") == sha:
                samples.append(
                    {
                        "bytes_done": row.get("bytes_done"),
                        "bytes_total": row.get("bytes_total"),
                        "chunks_done": row.get("chunks_done"),
                        "chunks_total": row.get("chunks_total"),
                        "state": row.get("state"),
                    }
                )
        device.wake()
    worker.join(timeout=30)
    require(not worker.is_alive(), f"{device.name} open did not finish during progress watch")
    require(outcome["error"] is None, f"{device.name} open failed during progress watch: {outcome['error']}")
    require(outcome["digest"] == sha, f"{device.name} open SHA-256 differs during progress watch")
    require(
        any((s.get("bytes_done") or 0) > 0 or (s.get("chunks_done") or 0) > 0 or s.get("state") for s in samples),
        f"{device.name}: no download progress for {sha}: {samples!r}",
    )
    return samples


def main() -> int:
    args = parse_args()
    root = Path(tempfile.mkdtemp(prefix="file-chunks-proof-"))
    # The relay accepts no blob larger than the existing single-blob limit.
    relay = Relay(Path(args.relay_bin), root, max_blob_bytes=32 * MEBI)
    devices = []
    try:
        relay.start()
        a = Device("A", args, root, relay)
        devices.append(a)
        b = Device("B", args, root, relay)
        devices.append(b)
        for device in devices:
            device.node.environment.pop("LASTDB_FILE_CHUNKS", None)
            # glibc keeps freed buffers of up to 32 MiB for reuse, and the ceiling is for what the
            # node holds: each larger buffer goes back to the system when the node frees it.
            device.node.environment["MALLOC_MMAP_THRESHOLD_"] = str(MEBI)
        summary = run_with_memory(args, root, relay, a, b)
        for name in ("peak_memory_a", "peak_memory_b"):
            require(
                summary[name] < MEMORY_CEILING,
                f"{name} {summary[name]} exceeds ceiling {MEMORY_CEILING}",
            )
        print(json.dumps({"file_chunks_proof": summary}, indent=2, sort_keys=True))
    finally:
        cleanup_owned(devices, (relay,))
    return 0


def run_with_memory(args, root, relay, a, b):
    # Capture A's peak before the final restart that disables the write flag.
    original_stop = a.stop
    peaks = []

    def stop():
        if a.node.process is not None:
            try:
                peaks.append(a.peak_memory_bytes())
            except (OSError, RuntimeError):
                pass
        original_stop()

    a.stop = stop
    try:
        summary = run(args, root, relay, a, b)
    finally:
        a.stop = original_stop
    summary["peak_memory_a"] = max([*peaks, a.peak_memory_bytes()])
    return summary


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:  # noqa: BLE001
        print(f"file_chunks_proof failed: {error}", file=sys.stderr)
        raise
