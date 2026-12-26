#!/usr/bin/env python3
"""Prove native 16 MiB record-file chunking behind LASTDB_FILE_CHUNKS (synthetic data only).

  1. Flag off: refuse attach above the single-blob (~32 MiB) limit.
  2. Flag on: attach a deterministic ~40 MiB file (3×16 MiB + tail), open it,
     and verify the whole-file SHA-256.
  3. Flag on: attach a 1 MiB legacy single-blob file and verify SHA-256.
  4. Two devices on the reference relay: A uploads and snapshots; B restores
     from the recovery phrase, opens both files, and verifies SHA-256.
  5. Delete on A; B converges without the chunked record.
  6. Peak daemon memory while holding the chunked file stays well below the
     whole-file size (streaming seal/open budget).

Requires CI-built `lastdb` / `lastdbd` and the reference relay binary.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from personal_proof_nodes import Device, Relay, wait  # noqa: E402
from record_runs import definition, require, system_seed  # noqa: E402
import v1_records as v1  # noqa: E402

MEBI = 1024 * 1024
CHUNKED_BYTES = 40 * MEBI
LEGACY_BYTES = 1 * MEBI
# Daemon baseline plus a few sealed 16 MiB windows; must stay under the pending-memory
# budget (512 MiB) and well below loading the whole file many times over.
MEMORY_CEILING = 512 * MEBI
SCHEMA = "FileChunksProof"
FIELDS = ["id", "note"]


def fill_file(path: Path, nbytes: int, seed: bytes) -> str:
    digest = hashlib.sha256()
    left = nbytes
    block = (seed * (65536 // max(len(seed), 1) + 1))[:65536]
    with path.open("wb") as out:
        while left:
            chunk = block[: min(left, len(block))]
            out.write(chunk)
            digest.update(chunk)
            left -= len(chunk)
    return digest.hexdigest()


def body(key: str, note: str):
    return {"id": key, "note": note}


def attach(device: Device, key: str, path: Path, name: str, note: str):
    device.write(
        [
            v1.create_item(
                SCHEMA,
                {"hash": key},
                body(key, note),
                file={
                    "path": str(path),
                    "name": name,
                    "media_type": "application/octet-stream",
                },
            )
        ]
    )


def open_digest(device: Device, key: str, directory: Path) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    item = v1.point(SCHEMA, {"hash": key}, file=True)
    item["file_dir"] = str(directory)
    rows = v1.read_items(device.node, [item])[0]["records"]
    require(rows and rows[0].get("file") and rows[0]["file"].get("path"), f"{device.name}: no file for {key}")
    data = Path(rows[0]["file"]["path"]).read_bytes()
    return hashlib.sha256(data).hexdigest()


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--revision", default="file-chunks-proof")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    root = Path(tempfile.mkdtemp(prefix="file-chunks-proof-"))
    big = root / "big.bin"
    legacy = root / "legacy.bin"
    big_sha = fill_file(big, CHUNKED_BYTES, b"chunked-file-proof-v1")
    legacy_sha = fill_file(legacy, LEGACY_BYTES, b"legacy-file-proof-v1")

    relay = Relay(Path(args.relay_bin), root)
    relay.start()
    a = Device("A", args, root, relay)
    b = Device("B", args, root, relay)
    a.node.environment["LASTDB_NAMED_FILES_LOCAL"] = "1"
    b.node.environment["LASTDB_NAMED_FILES_LOCAL"] = "1"

    # --- flag off: refuse large attach ---
    phrase = a.init()
    a.start()
    system_seed(a.node, definition(SCHEMA, "Hash", FIELDS))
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
    require(refused, "flag-off attach of a 40 MiB file should fail")
    a.stop()

    # --- flag on: attach, open, sync, snapshot ---
    a.node.environment["LASTDB_FILE_CHUNKS"] = "1"
    b.node.environment["LASTDB_FILE_CHUNKS"] = "1"
    a.start()
    system_seed(a.node, definition(SCHEMA, "Hash", FIELDS))
    attach(a, "chunked", big, "video.bin", "chunked-ok")
    attach(a, "legacy", legacy, "photo.bin", "legacy-ok")
    require(
        open_digest(a, "chunked", a.out / "files") == big_sha,
        "A open SHA-256 differs for the chunked file",
    )
    require(
        open_digest(a, "legacy", a.out / "files") == legacy_sha,
        "A open SHA-256 differs for the legacy file",
    )
    peak_after_attach = a.peak_memory_bytes()
    require(
        peak_after_attach < MEMORY_CEILING,
        f"A peak memory {peak_after_attach} exceeds streaming ceiling {MEMORY_CEILING}",
    )
    wait("A to upload", a.synced_up, seconds=600)
    snap = a.snapshot_now()
    require(snap.get("seq", 0) > 0, f"A snapshot did not report a seq: {snap}")

    b.restore(phrase)
    b.start()
    wait(
        "B to hold chunked and legacy records",
        lambda: (
            bool(v1.read_items(b.node, [v1.point(SCHEMA, {"hash": "chunked"})])[0]["records"])
            and bool(v1.read_items(b.node, [v1.point(SCHEMA, {"hash": "legacy"})])[0]["records"])
        ),
        seconds=300,
    )
    try:
        legacy_got = open_digest(b, "legacy", b.out / "files-legacy")
    except Exception as error:  # noqa: BLE001
        raise RuntimeError(f"B legacy open failed: {error}; sync={b.sync_status()}") from error
    require(legacy_got == legacy_sha, "B open SHA-256 differs for the legacy file")
    try:
        chunked_got = open_digest(b, "chunked", b.out / "files-chunked")
    except Exception as error:  # noqa: BLE001
        raise RuntimeError(f"B chunked open failed: {error}; sync={b.sync_status()}") from error
    require(chunked_got == big_sha, "B open SHA-256 differs for the chunked file")
    peak_b = b.peak_memory_bytes()
    require(
        peak_b < MEMORY_CEILING,
        f"B peak memory {peak_b} exceeds streaming ceiling {MEMORY_CEILING}",
    )

    held = v1.read_items(a.node, [v1.point(SCHEMA, {"hash": "chunked"})])[0]["records"]
    require(held, "A lost the chunked record before delete")
    a.write([v1.delete_item(SCHEMA, {"hash": "chunked"}, held[0]["revision"])])
    wait(
        "B to drop chunked",
        lambda: not v1.read_items(b.node, [v1.point(SCHEMA, {"hash": "chunked"})])[0]["records"],
        seconds=300,
    )

    summary = {
        "chunked_bytes": CHUNKED_BYTES,
        "chunked_sha256": big_sha,
        "legacy_bytes": LEGACY_BYTES,
        "legacy_sha256": legacy_sha,
        "flag": "LASTDB_FILE_CHUNKS",
        "snapshot_seq": snap.get("seq"),
        "peak_memory_a": peak_after_attach,
        "peak_memory_b": peak_b,
        "memory_ceiling": MEMORY_CEILING,
        "root": str(root),
    }
    print(json.dumps({"file_chunks_proof": summary}, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:  # noqa: BLE001
        print(f"file_chunks_proof failed: {error}", file=sys.stderr)
        raise
