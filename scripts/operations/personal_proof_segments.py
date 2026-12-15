"""Log segments for the personal database proof: a relay stores the signed entries of a batch as
one blob, and names it with one item keyed at the last seq (`docs/designs/relay-protocol.md`,
"Log segments"). These read stored and returned segment items as the entries they hold. An entry
is read as the view of its frame (`frame_view.view`); its frame is `entry["frame"]`.
"""
import hashlib
import json
import time
import urllib.error
import urllib.request

from frame_view import segment_frames, view, views
from record_runs import require

# Presigned store GETs (segment blobs, manifests, named files) can answer a bare 5xx; relay_post
# only retries signed routes, so the download itself asks again (at most eight times after the first).
_STORE_RETRIES = 8
_STORE_RETRY = (500, 502, 503, 504)


def store_download(url, headers, label, timeout=120):
    """Bytes of a presigned store object, retrying bare 5xx the way signed relay routes already do."""
    for tried in range(_STORE_RETRIES + 1):
        request = urllib.request.Request(url, headers=headers or {})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as answer:
                return answer.read()
        except urllib.error.HTTPError as error:
            if tried == _STORE_RETRIES or error.code not in _STORE_RETRY:
                raise
            print(f"   {label} download answered {error.code}; asking again", flush=True)
            time.sleep(min(16.0, 0.5 * 2 ** tried))
    raise AssertionError("unreachable")


def segment_lines(blob):
    """The signed entries a log segment's bytes hold: the frames, each after its length."""
    found = views(segment_frames(blob))
    if any(one is None for one in found):
        raise ValueError("a log segment holds bytes that are no signed frame")
    return found


def segment_blob(segment):
    """The bytes of a segment item's blob, fetched from its `url` with its `headers`."""
    digest = segment["sha256"]
    return store_download(segment["url"], segment.get("headers") or {},
                          f"segment blob {digest[:12]}", timeout=60)


def stored_items(directory):
    """The items a reference relay stream directory holds, ascending by key: `(key, value)`. An
    item is a signed entry stored at its seq, or a segment item stored at its last seq."""
    found = [(int(path.stem), path) for path in directory.glob("*.json") if path.stem.isdigit()]
    rows = []
    for key, path in sorted(found):
        try:
            rows.append((key, json.loads(path.read_text())))
        except FileNotFoundError:
            continue
    views([row["entry"] for _key, row in rows if isinstance(row.get("entry"), str)])  # one read for all of them
    return [(key, stored_row(row)) for key, row in rows]


def stored_row(row):
    """The item of one stored row (`relay_protocol::StoredRow`): the view of the signed entry,
    or `{"segment": {...}}` for a log segment."""
    require(row.get("row") == 2, f"a stored row names version {row.get('row')!r}, not 2")
    held = [name for name in ("entry", "segment") if name in row]
    require(len(held) == 1 and set(row) == {"row", held[0]}, f"a stored row holds {sorted(row)}")
    return view(row["entry"]) if held == ["entry"] else {"segment": row["segment"]}


def stored_entries(directory):
    """Every entry a reference relay stream directory holds, `{seq: entry}`. A segment item is read
    from its blob, `<relay data>/blobs/<sha256>`, three levels above `logs/<db>/<node>/<device>`."""
    blobs = directory.parents[3] / "blobs"
    entries = {}
    for key, value in stored_items(directory):
        segment = None if "kind" in value else value.get("segment")
        if segment is None:
            entries[key] = value
            continue
        try:
            raw = (blobs / segment["sha256"]).read_bytes()
        except FileNotFoundError:
            if not (directory / f"{key}.json").exists():
                continue
            raise
        held = segment_lines(raw)
        seqs = [entry["writer_seq"] for entry in held]
        require(seqs == list(range(segment["first_seq"], segment["last_seq"] + 1)),
                f"the segment at {key} holds entries {seqs[:1]}..{seqs[-1:]}, not {segment['first_seq']}..{key}")
        entries.update((entry["writer_seq"], entry) for entry in held)
    return entries


def expand_read(entries):
    """The entries of a `log/read` answer as views, with each segment item replaced by the entries
    its blob holds, fetched from the item's `url` with its `headers`."""
    found = []
    views([item for item in entries if isinstance(item, str)])  # one read for all of them
    for item in entries:
        if isinstance(item, str):
            found.append(view(item))
            continue
        segment = item["segment"]
        blob = segment_blob(segment)
        require(hashlib.sha256(blob).hexdigest() == segment["sha256"] and len(blob) == segment["bytes"],
                f"the segment blob {segment['sha256'][:12]} came back with other bytes")
        found += segment_lines(blob)
    return found
