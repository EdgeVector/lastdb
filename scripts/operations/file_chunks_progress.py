"""Busy-poll helpers for attached-file transfer progress during the file_chunks proof."""
from __future__ import annotations

import threading
import time

from personal_proof_nodes import Device
from record_runs import require

CHUNK_BYTES = 16 * 1024 * 1024
# 50 MiB file => 3 full chunks + 2 MiB tail, plus the sealed transfer manifest.
CHUNKED_CONTENT_PARTS = 4
CHUNKED_TRANSFER_PARTS = CHUNKED_CONTENT_PARTS + 1


def transfer_rows(device: Device, sha: str):
    reply, _, _ = device.node.call("/app/v6/transfers", {"sha": sha})
    return list(reply.get("transfers") or [])


def sample_row(row: dict) -> dict:
    return {
        "bytes_done": row.get("bytes_done"),
        "bytes_total": row.get("bytes_total"),
        "chunks_done": row.get("chunks_done"),
        "chunks_total": row.get("chunks_total"),
        "state": row.get("state"),
    }


def require_chunked_totals(samples: list[dict], label: str):
    require(
        any((s.get("chunks_total") or 0) >= CHUNKED_TRANSFER_PARTS for s in samples)
        or any((s.get("bytes_total") or 0) > CHUNK_BYTES for s in samples),
        f"{label}: progress did not report a multi-chunk transfer: {samples!r}",
    )


def require_no_premature_complete(samples: list[dict], label: str):
    """Complete must not appear before the open finishes, then restart."""
    saw_complete = False
    for sample in samples:
        state = sample.get("state")
        if state == "complete":
            saw_complete = True
            continue
        require(
            not saw_complete or state != "transferring",
            f"{label}: progress completed then restarted: {samples!r}",
        )


def watch_transfer(device: Device, sha: str, direction: str, label: str):
    """Busy-poll transfer progress until upload finishes. No fixed sleep for the observation loop."""
    samples = []
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        for row in transfer_rows(device, sha):
            if row.get("direction") == direction and row.get("sha") == sha:
                samples.append(sample_row(row))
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
    require_chunked_totals(samples, label)
    return samples


def require_complete_has_full_totals(samples: list[dict], label: str):
    """A complete row must already count the sealed manifest and every chunk."""
    for sample in samples:
        if sample.get("state") != "complete":
            continue
        require(
            (sample.get("chunks_total") or 0) >= CHUNKED_TRANSFER_PARTS
            and sample.get("chunks_done") == sample.get("chunks_total")
            and sample.get("bytes_done") == sample.get("bytes_total"),
            f"{label}: complete before the unified download finished: {sample!r}",
        )


def _poll_download(device: Device, sha: str, workers: list[threading.Thread], samples: list):
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and any(worker.is_alive() for worker in workers):
        for row in transfer_rows(device, sha):
            if row.get("direction") == "down" and row.get("sha") == sha:
                samples.append(sample_row(row))
        device.wake()


def watch_download(device: Device, key: str, sha: str, open_digest):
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
    _poll_download(device, sha, [worker], samples)
    worker.join(timeout=30)
    require(not worker.is_alive(), f"{device.name} open did not finish during progress watch")
    require(outcome["error"] is None, f"{device.name} open failed during progress watch: {outcome['error']}")
    require(outcome["digest"] == sha, f"{device.name} open SHA-256 differs during progress watch")
    require(
        any((s.get("bytes_done") or 0) > 0 or (s.get("chunks_done") or 0) > 0 or s.get("state") for s in samples),
        f"{device.name}: no download progress for {sha}: {samples!r}",
    )
    require_chunked_totals(samples, f"{device.name} download")
    require(
        any((s.get("chunks_total") or 0) >= CHUNKED_TRANSFER_PARTS for s in samples),
        f"{device.name}: download totals omitted the sealed manifest: {samples!r}",
    )
    require_no_premature_complete(samples, f"{device.name} download")
    require_complete_has_full_totals(samples, f"{device.name} download")
    return samples


def watch_overlapping_download(device: Device, key: str, sha: str, open_digest):
    """Two concurrent opens of the same SHA keep one aggregated lifecycle until both finish."""
    samples = []
    outcomes = [
        {"error": None, "digest": None},
        {"error": None, "digest": None},
    ]
    directories = [device.out / "open-overlap-a", device.out / "open-overlap-b"]

    def open_file(index: int):
        try:
            outcomes[index]["digest"] = open_digest(device, key, directories[index])
        except Exception as error:  # noqa: BLE001
            outcomes[index]["error"] = error

    workers = [
        threading.Thread(target=open_file, args=(0,), name=f"{device.name}-file-open-a"),
        threading.Thread(target=open_file, args=(1,), name=f"{device.name}-file-open-b"),
    ]
    for worker in workers:
        worker.start()
    _poll_download(device, sha, workers, samples)
    for worker in workers:
        worker.join(timeout=30)
        require(not worker.is_alive(), f"{device.name} overlapping open did not finish")
    for index, outcome in enumerate(outcomes):
        require(
            outcome["error"] is None,
            f"{device.name} overlapping open {index} failed: {outcome['error']}",
        )
        require(
            outcome["digest"] == sha,
            f"{device.name} overlapping open {index} SHA-256 differs",
        )
    require(
        any((s.get("bytes_done") or 0) > 0 or (s.get("chunks_done") or 0) > 0 for s in samples),
        f"{device.name}: no overlapping download progress for {sha}: {samples!r}",
    )
    require_chunked_totals(samples, f"{device.name} overlapping download")
    require_no_premature_complete(samples, f"{device.name} overlapping download")
    require_complete_has_full_totals(samples, f"{device.name} overlapping download")
    return samples
