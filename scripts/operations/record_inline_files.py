"""Schema-drop partition cleanup and home format refusals on a fresh CI home."""

from __future__ import annotations

import http.client
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

_OPS = Path(__file__).resolve().parent
_SCRIPTS = _OPS.parent
for _entry in (str(_OPS), str(_SCRIPTS)):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

from harness import (  # noqa: E402
    FORMAT, HOME_FORMAT, NODE_MARKER as PRIVATE_MARKER,
    poll_until, send_unix_request, source_constant, stop_process,
)
import v1_records as v1  # noqa: E402
from record_runs import (  # noqa: E402
    FIELDS as DROP_FIELDS, TTL_SECONDS, definition, mutation as run_mutation,
    require, system_seed, write,
)

TRACKED_HASHES = 40_050

MARKER_FILE = source_constant(FORMAT, "NODE_MARKER")
BOOT_ERROR = source_constant("lastdb_node/src/host/recovery.rs", "LAST_BOOT_ERROR_FILE")
RETIRED_MARKER = source_constant(FORMAT, "RETIRED_SHARED_NODE_BYTES")
RETIRED_DIR = source_constant(FORMAT, "RETIRED_SHARED_DIR")
REFUSAL = "node range admission: the node range format is unsupported"
RETIRED = "retired format: the dedicated shared home format is retired"
PANIC_MARKER = "LastDB panic"
DEADLINE_SECONDS = 120


def _retention_state(node, schema):
    current = node.call("/api/db/schema-retention", {"action": "get", "schema": schema})[0]
    hashes, cursor = [], None
    for _ in range(1_000):
        request = {"action": "partitions", "schema": schema, "limit": 256}
        if cursor:
            request["cursor"] = cursor
        page = node.call("/api/db/schema-retention", request)[0]
        hashes.extend(page["observed_hash_partitions"])
        following = page["next_cursor"]
        if following is None:
            current["observed_hash_partitions"] = sorted(hashes)
            return current
        require(following != cursor, "the partition page cursor did not advance")
        cursor = following
    raise RuntimeError("partition registry did not end in 1,000 pages")


def check_drop_tracking(node):
    for schema, expected in [("RecordAged", []), ("RecordDropKeep", ["aged"])]:
        current = _retention_state(node, schema)
        require(current["observed_hash_partitions"] == expected,
                f"{schema} partition tracking differs: {current}")
        require((current["retention_policy"] is None) == (schema == "RecordAged"),
                f"{schema} policy changed across the drop: {current}")
    rows = v1.read_items(node, [v1.range_read("RecordDropKeep", {"hash": "aged"})])[0]["records"]
    require(len(rows) == 1 and rows[0]["record"]["value"] == "kept", "the drop erased another schema")


def exercise_drop_tracking(node):
    key = f"{int(time.time()):020d}-kept"
    kept = definition("RecordDropKeep", "HashRange", DROP_FIELDS)
    system_seed(node, kept)
    node.call("/api/db/schema-retention",
              {"action": "set", "schema": kept["name"], "ttl_seconds": TTL_SECONDS})
    write(node, [run_mutation(kept["name"], {"hash": "aged", "range": key},
                              {"id": key, "bucket": "aged", "value": "kept"}, "create")])
    hashes = [f"drop-{number:05d}" for number in range(TRACKED_HASHES)]
    write(node, [run_mutation("RecordAged", {"hash": hash_key, "range": key},
                              {"id": key, "bucket": hash_key, "value": "drop"}, "create")
                 for hash_key in hashes])
    before = _retention_state(node, "RecordAged")
    require(before["observed_hash_partitions"] == ["aged"] + hashes,
            "the drop target does not hold the complete generated partition registry")
    node.call("/api/schemas/drop", {"schema": "RecordAged", "must_exist": True})
    again = node.call("/api/schemas/drop", {"schema": "RecordAged"})[0]
    require(not again["existed"], "the repeated schema drop was not an idempotent miss")
    system_seed(node, definition("RecordAged", "HashRange", DROP_FIELDS))
    check_drop_tracking(node)
    print(f"Schema drop: {TRACKED_HASHES + 1} tracked hashes removed in bounded batches; "
          "repeated drop, reinstall and other schema passed", flush=True)


def _wrong_bytes(marker):
    require(len(marker) > 2 and marker.endswith(b"\n"), "the private marker has no trailing line")
    changed = bytearray(marker)
    changed[-2] ^= 1
    return bytes(changed)


def _older_format(marker):
    prefix = f"format={HOME_FORMAT}\n".encode()
    require(marker.startswith(prefix), "the private marker does not start with the current format")
    claimed = HOME_FORMAT - 1
    require(claimed > 0, "there is no older format to claim")
    return f"format={claimed}\n".encode() + marker[len(prefix):]


def _serving(socket):
    if not socket.exists():
        return False
    try:
        send_unix_request(socket, "GET", "/health", timeout=2)
        return True
    except (OSError, TimeoutError, http.client.HTTPException):
        return False


def _expect_refusal(node, directory, label, refusal, prepare_home, expected_marker=None):
    directory.mkdir(mode=0o700)
    home = directory / "home"
    shutil.copytree(node.home, home, symlinks=True)
    store_path = home / node.store_dir().relative_to(node.home)
    marker_path = store_path / MARKER_FILE
    require(marker_path.read_bytes() == PRIVATE_MARKER, "the copy changed the node marker")
    prepare_home(store_path, marker_path)
    error_file = home / BOOT_ERROR
    error_file.unlink(missing_ok=True)
    log_path, socket = directory / "daemon.log", node.root / "r.sock"
    socket.unlink(missing_ok=True)
    with log_path.open("w") as log:
        process = subprocess.Popen(
            [str(node.binary), "--data-dir", str(home), "--socket-path", str(socket), *node.arguments],
            env=node.daemon_env(home), stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            outcome = poll_until(
                DEADLINE_SECONDS,
                lambda: "exited" if process.poll() is not None else ("opened" if _serving(socket) else None),
                interval=0.05, timeout_error=f"the {label} home neither exited nor opened")
            code, named, answer = process.returncode, [], (0, "")
            if outcome == "opened":
                status = json.loads(send_unix_request(socket, "GET", "/api/status", timeout=10)[1])
                named = status["status"]["databases"]["unavailable"]
                reply = send_unix_request(socket, "GET", "/api/db/native-status", timeout=10)
                answer = (reply[0], reply[1].decode("utf-8", "replace"))
        finally:
            stop_process(process, timeout=10, crash=True)
            socket.unlink(missing_ok=True)
    log_text = log_path.read_text(errors="replace")
    require(PANIC_MARKER not in log_text, f"the {label} home panicked instead of refusing the format")
    # A database that does not open does not stop the node. The default database is held to the rule of
    # every database: the node serves, the database is unavailable with the refusal, and its store is as it was.
    require(outcome == "opened", f"the {label} home did not start (exit {code}): {log_text[-500:]}")
    boot = error_file.read_text(errors="replace") if error_file.is_file() else ""
    require(refusal in boot, f"the {label} home started without {refusal!r} in its boot error: {boot[-500:]}")
    require(len(named) == 1 and refusal in named[0]["error"], f"/api/status of the {label} home names {named!r}")
    require(f"lastdbd: database {named[0]['id']} is unavailable" in log_text,
            f"the {label} daemon did not print the database it could not open")
    require(answer[0] == 503 and refusal in answer[1],
            f"a request to the default database of the {label} home answered HTTP {answer[0]} {answer[1][:300]}")
    if expected_marker is not None:
        observed = marker_path.read_bytes() if marker_path.is_file() else b""
        require(observed == expected_marker, f"startup rewrote the {label} node marker")
    shutil.rmtree(directory)
    print(f"Format refusal: the {label} home started, and its default database is unavailable with {refusal}",
          flush=True)


def exercise_format_refusal(node):
    require(node.process is None, "stop the daemon before copying its home")
    marker = (node.store_dir() / MARKER_FILE).read_bytes()
    require(marker == PRIVATE_MARKER, "the generated home marker is not the current private marker")
    changed, previous = _wrong_bytes(marker), _older_format(marker)
    require(changed != previous, "the two refused markers are the same")
    require(changed.startswith(f"format={HOME_FORMAT}\n".encode()),
            "the altered marker no longer claims the current format")
    require(previous.startswith(f"format={HOME_FORMAT - 1}\n".encode()),
            "the older marker does not claim the previous format")
    root = node.root / "format-refusal"
    root.mkdir(mode=0o700)
    for name, bad, label, refusal in (
        ("wrong-bytes", changed, "altered marker bytes", REFUSAL),
        ("older-format", previous, f"format {HOME_FORMAT - 1} marker", REFUSAL),
        ("retired-shared", RETIRED_MARKER, "retired shared marker", RETIRED),
    ):
        require(bad != PRIVATE_MARKER, f"{label} is still an admitted marker")
        _expect_refusal(node, root / name, label, refusal, lambda _s, p, b=bad: p.write_bytes(b), bad)
    _expect_refusal(node, root / "retired-directory", "disk-private directory", RETIRED,
                    lambda s, _p: (s / RETIRED_DIR).mkdir(mode=0o700))
    print("Format refusal: altered bytes and an older format left the default database unavailable as "
          "unsupported; the retired shared marker and disk-private directory left it unavailable as retired",
          flush=True)
