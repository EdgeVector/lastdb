"""Busy-poll helpers for attached-file transfer progress during the file_chunks proof."""
from __future__ import annotations

import threading
import time

from personal_proof_nodes import Device
from record_runs import require

CHUNK_BYTES = 16 * 1024 * 1024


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
    require(
        any((s.get("chunks_total") or 0) >= 2 for s in samples)
        or any((s.get("bytes_total") or 0) > CHUNK_BYTES for s in samples),
        f"{label}: progress did not report a multi-chunk transfer: {samples!r}",
    )
    return samples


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
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and worker.is_alive():
        for row in transfer_rows(device, sha):
            if row.get("direction") == "down" and row.get("sha") == sha:
                samples.append(sample_row(row))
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
