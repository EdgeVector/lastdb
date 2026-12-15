"""Signed log entries as the proofs read them: a frame, and a view of its fields.

This file holds no definition of a frame. The layout of a frame is in
`contracts/mutation_log/src/frame.rs`, and the proofs read and sign frames with the product's own
code: `reference_relay frames` (`reference_relay/src/frames.rs`). `view` sends frames to that
program and returns what it read; `sign_data` asks it for one signed data entry, for the proofs
that put an entry on a relay themselves.

In JSON an entry is the base64url text of its frame, without padding. `view(...)["frame"]` holds
that text. What stays here is not about frames: the text form, the list of frames in a log
segment, and where the program is.
"""
import base64
import json
import os
from pathlib import Path
import struct
import subprocess

ROOT = Path(__file__).resolve().parents[2]
TOOL_ENV = "LASTDB_FRAME_TOOL"
# A frame fits in one relay request. Longer bytes (a sealed file) are not sent to the program.
MAX_FRAME_BYTES = 6 * 1024 * 1024
_tool = None
_seen = {}


def use_tool(binary):
    """Read and sign frames with this `reference_relay` binary (a proof that starts a relay names its binary)."""
    global _tool
    _tool = Path(binary)


def _program():
    named = os.environ.get(TOOL_ENV)
    candidates = [Path(named)] if named else []
    candidates += [_tool] if _tool else []
    candidates += [ROOT / "target" / "debug" / "reference_relay", ROOT / "target" / "release" / "reference_relay"]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise RuntimeError(f"no reference_relay binary to read frames with: set {TOOL_ENV} or build reference_relay")


def _ask(request):
    done = subprocess.run([str(_program()), "frames"], input=json.dumps(request).encode(), capture_output=True,
                          timeout=300, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"reference_relay frames failed: {done.stderr.decode(errors='replace').strip()}")
    return json.loads(done.stdout)


def text_of(frame):
    """The JSON text of a frame."""
    return base64.urlsafe_b64encode(frame).rstrip(b"=").decode()


def frame_of(text):
    """The bytes of a frame from its JSON text."""
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def views(entries):
    """What each entry is, from its frame (bytes) or its JSON text: a dict of its fields, or None for
    bytes that are no frame whose signature verifies. One call of the program reads all of them, and a
    frame is read once."""
    texts = [entry if isinstance(entry, str) else text_of(bytes(entry)) if len(entry) <= MAX_FRAME_BYTES else None
             for entry in entries]
    fresh = sorted({text for text in texts if text is not None and text not in _seen})
    answers = dict(zip(fresh, _ask({"view": fresh}))) if fresh else {}
    _seen.update((text, found) for text, found in answers.items() if found is not None)
    return [dict(_seen[text]) if text in _seen else None for text in texts]


def view(entry):
    """The fields of one entry, from its frame (bytes) or its JSON text."""
    (found,) = views([entry])
    if found is None:
        raise ValueError("these bytes are no signed frame")
    return found


def sign_data(key, database, stream, seq, prev, time_ms, seen, sealed, file=None, proposal=None):
    """Sign one direct data entry with `key` (the 32 bytes of an Ed25519 private key) at one place
    of a stream. Returns the bytes of its frame."""
    answer = _ask({"sign_data": {
        "signing_key": bytes(key).hex(), "database": database, "stream": stream, "seq": seq, "prev": prev,
        "time": time_ms, "seen": list(seen), "sealed": text_of(sealed), "file": file, "proposal": proposal,
    }})
    return frame_of(answer["frame"])


def with_bad_signature(frame):
    """The same frame with one bit changed, so its signature does not verify: no relay and no node
    accepts it."""
    raw = bytearray(frame)
    raw[40] ^= 0x01
    return bytes(raw)


def segment_frames(blob):
    """The frames a log segment's bytes hold: a four-byte big-endian length before each."""
    frames, at = [], 0
    while at < len(blob):
        (length,) = struct.unpack(">I", blob[at:at + 4])
        if length == 0 or at + 4 + length > len(blob):
            raise ValueError("a log segment is not a list of frames")
        frames.append(blob[at + 4:at + 4 + length])
        at += 4 + length
    return frames


def _views(frames):
    """The views of `frames`, or none when one of them is no frame this build understands."""
    found = views(frames)
    if any(one is None or one["kind"] == "not_understood" for one in found):
        return []
    return found


def entries_in(data):
    """The views of the signed entries that some bytes hold: a stored row of a relay, a `log/read`
    answer, the bytes of a log segment, or one frame. Other bytes (a sealed file, a manifest, a
    segment item) hold none."""
    try:
        loaded = json.loads(data)
    except ValueError:
        try:
            held = _views(segment_frames(data))
        except (ValueError, struct.error):
            held = []
        return held or _views([data])
    if isinstance(loaded, dict):
        loaded = [loaded["entry"]] if "entry" in loaded else loaded.get("entries", [])
    if not isinstance(loaded, list):
        return []
    return [one for text in loaded if isinstance(text, str) for one in _views([text])]
