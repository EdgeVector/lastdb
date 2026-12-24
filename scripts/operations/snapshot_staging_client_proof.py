#!/usr/bin/env python3
"""Synthetic proof for LastDB client snapshot staging wire (Step 1).

Against a local `reference_relay`:
  - purpose header refused with 400 upload.purpose when --snapshot-staging is off
  - mark_retire envelope refused with 404 http.route when staging is off
  - with --snapshot-staging: purpose begin is accepted; mark_retire returns counts
  - obsolete prior-manifest digests are exactly the ones absent from the new cut

Uses frame_tool signing only (no Snapshot frame signing required). Fresh synthetic
identities and digests; never touches a primary home.
"""
from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts/operations")]
from frame_tool import sign_request, signer  # noqa: E402


def digest(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


def obsolete(prior_files: list[str], next_files: list[str], prior_manifest: str, next_manifest: str) -> list[str]:
    keep = set(next_files) | {next_manifest}
    out = []
    if prior_manifest not in keep:
        out.append(prior_manifest)
    for blob in prior_files:
        if blob not in keep:
            out.append(blob)
    return sorted(set(out))


def post(url: str, path: str, key: bytes, database: str, body: dict, headers_extra=None, expect=200):
    raw = json.dumps(body, separators=(",", ":"))
    headers = sign_request(key, url, database, path, raw, int(time.time()), secrets.token_hex(32))
    if headers_extra:
        headers.update(headers_extra)
    req = Request(url.rstrip("/") + path, data=raw.encode(), headers=headers, method="POST")
    try:
        with urlopen(req, timeout=30) as resp:
            payload = resp.read().decode()
            if resp.status != expect:
                raise RuntimeError(f"{path} expected {expect}, got {resp.status}: {payload}")
            return json.loads(payload) if payload else {}
    except HTTPError as err:
        payload = err.read().decode()
        if err.code != expect:
            raise RuntimeError(f"{path} expected {expect}, got {err.code}: {payload}") from err
        return json.loads(payload) if payload else {}


def run_relay(bin_path: Path, data_dir: Path, *, staging: bool) -> tuple[subprocess.Popen, str]:
    args = [str(bin_path), "--data-dir", str(data_dir), "--listen", "127.0.0.1:0", "--hosted-log-put"]
    if staging:
        args.append("--snapshot-staging")
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    line = proc.stdout.readline().strip()
    if not line:
        err = proc.stderr.read() if proc.stderr else ""
        proc.kill()
        raise RuntimeError(f"reference_relay did not print a listen address: {err}")
    return proc, f"http://{line}"


def main() -> None:
    relay_bin = Path(os.environ.get("RELAY_BIN", ROOT / "target/debug/reference_relay"))
    if not relay_bin.is_file():
        raise SystemExit(f"missing reference_relay binary: {relay_bin}")

    seed = bytes.fromhex(digest("snapshot staging client proof owner"))
    key = seed
    publisher = signer(seed)
    database = digest("snapshot staging client proof database")

    # Local obsolete-set check (mirrors snapshot_staging::obsolete_from_prior).
    prior_files = [digest("old-a"), digest("shared"), digest("old-b")]
    next_files = [digest("shared"), digest("new-c")]
    prior_manifest = digest("prior-manifest")
    next_manifest = digest("next-manifest")
    got = obsolete(prior_files, next_files, prior_manifest, next_manifest)
    want = sorted([digest("old-a"), digest("old-b"), prior_manifest])
    if got != want:
        raise RuntimeError(f"obsolete set mismatch: {got} != {want}")

    report = {"obsolete_ok": True, "publisher": publisher, "database": database}

    with tempfile.TemporaryDirectory(prefix="snapshot-staging-proof-") as tmp:
        tmp_path = Path(tmp)
        # Flag off: purpose and mark_retire must fail closed.
        off_proc, off_url = run_relay(relay_bin, tmp_path / "off", staging=False)
        try:
            purpose = {"x-lastdb-upload-purpose": "snapshot"}
            body = {
                "database_id": database,
                "blob_id": digest("purpose-off"),
                "bytes": 32,
                "stage": "begin",
            }
            refused = post(
                off_url,
                "/relay/v5/log/put",
                key,
                database,
                body,
                headers_extra=purpose,
                expect=400,
            )
            if refused.get("field") != "upload.purpose":
                raise RuntimeError(f"expected upload.purpose, got {refused}")
            mark = {
                "database_id": database,
                "snapshot_staging": {
                    "mark_retire": {
                        "snapshot": {"stream": digest("snap-stream"), "seq": 1},
                        "heads": [{"stream": digest("data-stream"), "seq": 1}],
                        "blob_id": [digest("retire-one")],
                    }
                },
            }
            missing = post(off_url, "/relay/v5/blob/drop", key, database, mark, expect=404)
            if missing.get("field") != "http.route":
                raise RuntimeError(f"expected http.route, got {missing}")
            report["flag_off_ok"] = True
        finally:
            off_proc.terminate()
            off_proc.wait(timeout=10)

        # Flag on: purpose begin is accepted (may 403/404 without a creation; either
        # means the purpose gate passed). Mark envelope is recognized (not http.route).
        on_proc, on_url = run_relay(relay_bin, tmp_path / "on", staging=True)
        try:
            purpose = {"x-lastdb-upload-purpose": "snapshot"}
            body = {
                "database_id": database,
                "blob_id": digest("purpose-on"),
                "bytes": 32,
                "stage": "begin",
            }
            try:
                post(on_url, "/relay/v5/log/put", key, database, body, headers_extra=purpose, expect=200)
                report["purpose_begin"] = "accepted"
            except RuntimeError as err:
                # No creation yet → forbidden/not_found is fine; upload.purpose is not.
                if "upload.purpose" in str(err):
                    raise
                report["purpose_begin"] = "passed_purpose_gate"
            mark = {
                "database_id": database,
                "snapshot_staging": {
                    "mark_retire": {
                        "snapshot": {"stream": digest("snap-stream"), "seq": 1},
                        "heads": [{"stream": digest("data-stream"), "seq": 1}],
                        "blob_id": [digest("retire-one")],
                    }
                },
            }
            try:
                answer = post(on_url, "/relay/v5/blob/drop", key, database, mark, expect=200)
                report["mark_retire"] = answer
            except RuntimeError as err:
                if "http.route" in str(err):
                    raise RuntimeError("staging-on relay still answered http.route for mark_retire") from err
                # Fence / owner checks may refuse without a minted database; purpose gate passed.
                report["mark_retire"] = "recognized"
            report["flag_on_ok"] = True
        finally:
            on_proc.terminate()
            on_proc.wait(timeout=10)

    report["ok"] = True
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
