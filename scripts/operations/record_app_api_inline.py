"""Inline file round-trip proof on POST /app/write and POST /app/read."""

import base64
import hashlib
import json
import os
from pathlib import Path
import shutil

from v1_records import contract  # noqa: E402
from harness import send_unix_request
from record_app_api_calls import BY_ID, by_id, delete, error_body, read, replace, stored, write
from record_runs import require

MAX_INLINE_BYTES = 64 * 1024


def _expected(name, media_type, payload):
    return {
        "name": name,
        "media_type": media_type,
        "size": len(payload),
        "blob_id": hashlib.sha256(payload).hexdigest(),
        "data": base64.b64encode(payload).decode("ascii"),
    }


def exercise(node):
    """Inline files are fetched along with the record on point, range, and app-socket reads."""
    folder = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True) / f"app-api-inline-{os.getpid()}"
    folder.mkdir(mode=0o700)
    try:
        _run(node, folder)
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def _run(node, folder):
    first_bytes = bytes(range(256)) * 12
    second_bytes = b"replaced inline payload\n"
    large_bytes = b"x" * (MAX_INLINE_BYTES + 1)
    first_path = folder / "thumb.bin"
    second_path = folder / "note.txt"
    large_path = folder / "too-big.bin"
    big_file_path = folder / "attachment.bin"
    first_path.write_bytes(first_bytes)
    second_path.write_bytes(second_bytes)
    large_path.write_bytes(large_bytes)
    big_file_path.write_bytes(b"regular file bytes")

    first_link = {"path": str(first_path), "name": "thumb.bin", "media_type": "application/octet-stream"}
    second_link = {"path": str(second_path), "name": "note.txt", "media_type": "text/plain"}
    file_link = {"path": str(big_file_path), "name": "attachment.bin", "media_type": "application/octet-stream"}

    rev1 = write(node, {**by_id("inlined", "binline", "v1"), "file": file_link, "inline_file": first_link})[0]
    first_path.unlink()

    want1 = _expected("thumb.bin", "application/octet-stream", first_bytes)
    point = stored(node, "inlined")
    require(point["inline_file"] == want1, "point read inline_file differs: " + repr(point["inline_file"]))
    require(point["file"] is not None and point["file"]["name"] == "attachment.bin",
            "point read dropped regular file beside inline_file")

    via_range = read(node, {"kind": "range", "schema": BY_ID, "via": "bucket", "range": {"kind": "all", "hash": "binline"}})[0]["records"]
    require(len(via_range) == 1 and via_range[0]["inline_file"] == want1,
            "range read inline_file differs: " + repr(via_range))

    app_id = node.call(
        "/api/apps/register",
        {"app_api_version": contract.APP_API_VERSION, "app": "inline-reader", "access": {"read": [BY_ID], "write": [], "extensions": []}},
    )[0]["app"]
    status, raw, _, _, _ = send_unix_request(
        Path(node.socket).with_name("apps.sock"), "POST", "/app/read",
        {"reads": [{"kind": "key", "schema": BY_ID, "key": {"hash": "inlined"}}]},
        {"Content-Type": "application/json", "X-LastDB-App": app_id},
    )
    app_inline = json.loads(raw)["results"][0]["records"][0]["inline_file"]
    require(status == 200 and app_inline == want1,
            f"app socket read did not return inline_file data: {status} {app_inline!r}")

    keys_page = read(node, {"kind": "key_list", "schema": BY_ID, "limit": 50})[0]
    require("records" not in keys_page and any(k["hash"] == "inlined" for k in keys_page["keys"]),
            "keys_only read did not omit records or missed key")

    rev2 = write(node, replace("inlined", "binline", "v2", rev1))[0]
    require(stored(node, "inlined")["inline_file"] == want1,
            "replace without inline_file dropped the inline file")

    rev3 = write(node, {**replace("inlined", "binline", "v3", rev2), "inline_file": second_link})[0]
    want2 = _expected("note.txt", "text/plain", second_bytes)
    require(stored(node, "inlined")["inline_file"] == want2,
            "replace with new inline_file did not update inline_file data")

    rev4 = write(node, {**replace("inlined", "binline", "v4", rev3), "inline_file": None})[0]
    cleared = stored(node, "inlined")
    require(cleared["inline_file"] is None and cleared["file"] is not None,
            "clearing inline_file did not leave regular file intact: " + repr(cleared))

    # The last two bodies break the contract on purpose: a create cannot clear a file, and a
    # delete takes no file.
    # A delete has no inline_file member, so that body is unknown_fields.
    for bad_item, unchecked, code in (
        ({**by_id("inline-bad", "binline", "v"), "inline_file": {"path": str(large_path)}}, False, "invalid_request"),
        ({**by_id("inline-bad", "binline", "v"), "inline_file": None}, True, "invalid_request"),
        ({**delete(BY_ID, {"hash": "inlined"}, rev4), "inline_file": second_link}, True, "unknown_fields"),
    ):
        status, reply = error_body(node, "/app/write", {"mutations": [bad_item]}, unchecked=unchecked)
        require(status == 400 and reply["error"]["code"] == code,
                f"invalid inline_file write was not refused with {code}: {status} {reply!r}")

    write(node, delete(BY_ID, {"hash": "inlined"}, rev4))
    require(stored(node, "inlined") is None, "deleted inline_file record still reads")
    print("App API inline_file: create, point/range/app-socket read with base64 data, "
          "replace keep/update/clear, size cap and delete passed", flush=True)
