"""Read the transfer evidence that a Direct Sync node writes."""
from __future__ import annotations

import json

from record_runs import require


def json_lines(path):
    if not path.is_file():
        return []
    data = path.read_bytes()
    # A writer may still be appending the final line.
    complete = data[:data.rfind(b"\n") + 1]
    rows = [json.loads(line) for line in complete.splitlines() if line]
    for row in rows:
        require(isinstance(row, dict) and row.get("version") == 1,
                "unsupported transport evidence record")
        require(not row.get("truncated"), "transport evidence was truncated")
    return rows


def object_kind(path):
    if not isinstance(path, str):
        return None
    parts = path.split("/")
    if len(parts) == 5 and parts[:3] == ["r2-sync", "v1", "o"] and parts[4] == "inventory":
        return "inventory"
    if len(parts) >= 5 and parts[:3] == ["r2-sync", "v1", "p"]:
        tail = parts[4:]
    elif len(parts) >= 7 and parts[:3] == ["r2-sync", "v1", "o"] and parts[4] == "d":
        tail = parts[6:]
        if len(tail) in (4, 5) and tail[0] == "g":
            tail = tail[2:]
    else:
        return None
    if len(tail) == 1 and tail[0] in ("latest", "streams", "grants"):
        return tail[0]
    if len(tail) == 2 and tail[0] in ("facts", "end"):
        return {"facts": "facts", "end": "stream_end"}[tail[0]]
    if len(tail) == 3 and tail[0] == "snapshot":
        return {"manifests": "snapshot_manifest", "files": "snapshot_file"}.get(tail[1])
    return "bundle" if len(tail) == 3 and tail[0] == "published" else None
