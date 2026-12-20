"""Log segments for the personal database proof: a relay stores the signed entries of a batch as
one blob, and names it with one item keyed at the last seq (`docs/designs/relay-protocol.md`,
"Log segments"). These read stored and returned segment items as the entries they hold. An entry
is read as the view of its frame (`frame_tool.view`); its frame is `entry["frame"]`.
"""
import hashlib
import json
import time
import urllib.error
import urllib.request

from frame_tool import segment_views, view, views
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
    found = segment_views(blob)
    if found is None:
        raise ValueError("a log segment holds bytes that are no list of signed frames")
    return found


class MissingSegment(RuntimeError):
    """A listed segment disappeared before download. Never retain the signed URL."""

    def __init__(self, segment):
        self.stream = segment["stream"]
        self.last_seq = segment["last_seq"]
        super().__init__(f"HTTP 404 downloading the segment through entry {self.last_seq}")


def segment_blob(segment):
    """The bytes of a segment item's blob, fetched from its `url` with its `headers`."""
    digest = segment["blob_id"]
    try:
        return store_download(segment["url"], segment.get("headers") or {},
                              f"segment blob {digest[:12]}", timeout=60)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        raise MissingSegment(segment) from None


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
    require(row.get("row") == 3, f"a stored row names version {row.get('row')!r}, not 3")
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
            raw = (blobs / segment["blob_id"]).read_bytes()
        except FileNotFoundError:
            if not (directory / f"{key}.json").exists():
                continue
            raise
        held = segment_lines(raw)
        seqs = [entry["seq"] for entry in held]
        require(seqs == list(range(segment["first_seq"], segment["last_seq"] + 1)),
                f"the segment at {key} holds entries {seqs[:1]}..{seqs[-1:]}, not {segment['first_seq']}..{key}")
        entries.update((entry["seq"], entry) for entry in held)
    return entries


def expand_read(entries):
    """The entries of a `log/read` answer as views, with each segment item replaced by the entries
    its blob holds, fetched from the item's `url` with its `headers`. An item is tagged by `kind`
    (`entry` or `segment`); an item of another kind is skipped, as the node skips it."""
    found = []
    views([item["entry"] for item in entries if item.get("kind") == "entry"])  # one read for all of them
    for item in entries:
        if item.get("kind") == "entry":
            found.append(view(item["entry"]))
            continue
        if item.get("kind") != "segment":
            continue
        segment = item["segment"]
        blob = segment_blob(segment)
        require(hashlib.sha256(blob).hexdigest() == segment["blob_id"] and len(blob) == segment["bytes"],
                f"the segment blob {segment['blob_id'][:12]} came back with other bytes")
        found += segment_lines(blob)
    return found
