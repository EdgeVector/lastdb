"""Signed log entries as the proofs read them: a frame, and a view of its fields.

An entry is its frame (`contracts/mutation_log/src/frame.rs`):

    signer(32) | signature(64) | label | 0x00 | database(32) | stream(32) | seq(8) | prev(32)
    | time(8) | n(2) | n x seen(32) | body

In JSON it is the base64url text of the frame, without padding. The entry id is SHA-256 of the
frame. `view` reads a frame into a dict for the checks of a proof; the frame is the thing a proof
sends, and `view(...)["frame"]` holds its text. `author` signs a frame, for the proofs that put
an entry on a relay themselves.
"""
import base64
import hashlib
import struct

LABELS = {"log.create": "birth", "log.grant": "grant", "log.data": "data", "log.proposal": "data",
          "log.heads": "heads", "log.snapshot": "snapshot"}
ROLES = ("read", "submit", "write")
ZERO = "0" * 64
FLAG_FILE, FLAG_PROPOSAL = 0x01, 0x02


def text_of(frame):
    """The JSON text of a frame."""
    return base64.urlsafe_b64encode(frame).rstrip(b"=").decode()


def frame_of(text):
    """The bytes of a frame from its JSON text."""
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class _Reader:
    def __init__(self, raw):
        self.raw, self.at = raw, 0

    def take(self, count):
        if self.at + count > len(self.raw):
            raise ValueError("a frame ends before its fields")
        found = self.raw[self.at:self.at + count]
        self.at += count
        return found

    def hex32(self):
        return self.take(32).hex()

    def u64(self):
        return struct.unpack(">Q", self.take(8))[0]

    def u16(self):
        return struct.unpack(">H", self.take(2))[0]

    def rest(self):
        found = self.raw[self.at:]
        self.at = len(self.raw)
        return found


def _body(label, reader, signer):
    if label == "log.create":
        return {"db_salt": reader.hex32()}
    if label == "log.grant":
        grantee = reader.hex32()
        role, until_ms, renew = reader.take(1)[0], reader.u64(), reader.u64()
        return {"grantee": "any" if grantee == ZERO else grantee, "role": ROLES[role], "until_ms": until_ms,
                "renew_until_ms": renew or None}
    if label == "log.data":
        flags = reader.take(1)[0]
        file = reader.hex32() if flags & FLAG_FILE else None
        proposal = reader.hex32() if flags & FLAG_PROPOSAL else None
        return {"stream": "direct", "file": {"sha256": file} if file else None, "incorporated_from": proposal,
                "sealed_bytes": len(reader.rest())}
    if label == "log.proposal":
        return {"stream": "proposal", "file": None, "one_time_public": reader.hex32(),
                "sealed_bytes": len(reader.rest())}
    if label == "log.heads":
        return {"heads": [{"device_id": reader.hex32(), "writer_seq": reader.u64(), "entry_hash": reader.hex32()}
                          for _ in range(reader.u16())]}
    if label == "log.snapshot":
        manifest, size = reader.hex32(), reader.u64()
        through = [{"node_key": reader.hex32(), "device_id": reader.hex32(), "writer_seq": reader.u64(),
                    "entry_hash": reader.hex32(), "order": reader.u64()} for _ in range(reader.u16())]
        for position in through:
            position["own"] = position["node_key"] == signer
        return {"manifest_sha256": manifest, "manifest_bytes": size, "through": through}
    reader.rest()
    return {}


def view(entry):
    """The fields of one entry, from its frame (bytes) or its JSON text. The signature is not
    checked here: the relay and the node check it."""
    frame = frame_of(entry) if isinstance(entry, str) else bytes(entry)
    reader = _Reader(frame)
    signer, signature = reader.hex32(), reader.take(64)
    end = frame.index(b"\x00", reader.at)
    label = frame[reader.at:end].decode()
    reader.at = end + 1
    found = {"label": label, "kind": LABELS.get(label, label), "node_key": signer, "database_id": reader.hex32(),
             "device_id": reader.hex32(), "writer_seq": reader.u64(), "prev_hash": reader.hex32(),
             "time": reader.u64()}
    found["lamport"] = found["time"]
    found["seen_heads"] = [reader.hex32() for _ in range(reader.u16())]
    found.update(_body(label, reader, signer))
    if reader.at != len(frame):
        raise ValueError(f"bytes follow the body of a {label} frame")
    found.update(frame=text_of(frame), frame_bytes=len(frame), id=hashlib.sha256(frame).hexdigest(),
                 signature=signature.hex())
    return found


def author(key, label, database, stream, seq, prev, time_ms, seen, body):
    """Sign one frame with `key` (an Ed25519 private key). Returns its bytes."""
    from cryptography.hazmat.primitives import serialization
    signer = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    cited = sorted(bytes.fromhex(one) for one in seen)
    signed = (label.encode() + b"\x00" + bytes.fromhex(database) + bytes.fromhex(stream) + struct.pack(">Q", seq)
              + bytes.fromhex(prev) + struct.pack(">QH", time_ms, len(cited)) + b"".join(cited) + body)
    return signer + key.sign(signed) + signed


def data_body(sealed, file=None, proposal=None):
    """The body of a `log.data` frame."""
    flags = (FLAG_FILE if file else 0) | (FLAG_PROPOSAL if proposal else 0)
    return bytes([flags]) + bytes.fromhex(file or "") + bytes.fromhex(proposal or "") + sealed


def with_bad_signature(frame):
    """The same frame with one bit of its signature changed: no relay and no node accepts it."""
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
    found = []
    for frame in frames:
        try:
            one = view(frame)
        except (ValueError, IndexError, struct.error):
            return []
        if one["label"] not in LABELS:
            return []
        found.append(one)
    return found


def entries_in(data):
    """The views of the signed entries that some bytes hold: a stored row of a relay, a `log/read`
    answer, the bytes of a log segment, or one frame. Other bytes (a sealed file, a manifest, a
    segment item) hold none."""
    import json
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
