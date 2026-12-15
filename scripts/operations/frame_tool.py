"""The proofs' client of `frame-tool`, the program that reads, signs and changes frames.

A proof holds no definition of a frame, a label, the encryption wrapper or a request signature.
Those are in the contract crates, and `frame-tool` (`contracts/relay_protocol/src/bin/frame_tool/main.rs`)
is the program of those crates that a script calls: this file starts it, sends one JSON request
and returns the JSON answer. In a proof a frame is its text, as an entry is in JSON.

The program is `$LASTDB_FRAME_TOOL`, or `target/debug/frame-tool`, or `target/release/frame-tool`
(`cargo build -p relay_protocol --features frame-tool --bin frame-tool`).
"""
import base64
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
TOOL_ENV = "LASTDB_FRAME_TOOL"
BUILD = "cargo build -p relay_protocol --features frame-tool --bin frame-tool"
_seen = {}


def _program():
    named = os.environ.get(TOOL_ENV)
    candidates = [Path(named)] if named else []
    candidates += [ROOT / "target" / "debug" / "frame-tool", ROOT / "target" / "release" / "frame-tool"]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    raise RuntimeError(f"no frame-tool to read frames with: set {TOOL_ENV} or run `{BUILD}`")


def _ask(request):
    done = subprocess.run([str(_program())], input=json.dumps(request).encode(), capture_output=True,
                          timeout=300, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"frame-tool failed: {done.stderr.decode(errors='replace').strip()}")
    return json.loads(done.stdout)


def as_text(raw):
    """Bytes as JSON carries them: base64url without padding."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def as_bytes(text):
    """The bytes of a JSON text of bytes: for a search of plain content in them, never to read a field."""
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def views(texts):
    """What each frame text is: a dict of the fields of its frame, or None for text that is no frame
    whose signature verifies. One call of the program reads all of them, and a frame is read once."""
    texts = list(texts)
    fresh = sorted({text for text in texts if text not in _seen})
    answers = dict(zip(fresh, _ask({"view": fresh}))) if fresh else {}
    _seen.update((text, found) for text, found in answers.items() if found is not None)
    return [dict(_seen[text]) if text in _seen else None for text in texts]


def view(text):
    """The fields of one entry, from its frame text."""
    (found,) = views([text])
    if found is None:
        raise ValueError("this text is no signed frame")
    return found


def segment_views(blob):
    """The views of the frames a log segment's bytes hold, or None for bytes that are no segment of frames."""
    return _ask({"segment": as_text(blob)})


def sign_data(key, database, stream, seq, prev, time_ms, seen, sealed=None, plain=None, read_key=None, nonce=None):
    """One direct data entry signed with `key` (the 32 bytes of an Ed25519 private key) at one place of a
    stream, as frame text. Its sealed bytes are `sealed`, or the program seals the text `plain` under
    `read_key` (hex) with the 12 random bytes `nonce`, bound to the place of the entry."""
    request = {"signing_key": bytes(key).hex(), "database": database, "stream": stream, "seq": seq, "prev": prev,
               "time": time_ms, "seen": list(seen)}
    if sealed is not None:
        request["sealed"] = as_text(sealed)
    else:
        request.update(plain=plain, read_key=read_key, nonce=as_text(nonce))
    return _ask({"sign_data": request})["frame"]


def change_signature(text):
    """The same frame with a signature that does not verify: no relay and no node accepts it."""
    return _ask({"change_signature": text})["frame"]


def sign_request(key, relay_url, database, path, body, issued_at, nonce):
    """The headers of one relay request signed with `key`, as the node signs it. `relay_url` is the base
    URL of the relay (the signature covers its host), `body` the exact text of the request body,
    `issued_at` the time in seconds and `nonce` 32 random bytes in hex."""
    return _ask({"sign_request": {"signing_key": bytes(key).hex(), "relay_url": relay_url, "database_id": database,
                                  "path": path, "body": body, "issued_at_secs": issued_at, "nonce": nonce}})["headers"]


def signer(key):
    """The public key (64 hex) of the Ed25519 seed `key`: the `signer` of a frame and of a relay request."""
    return _ask({"signer": bytes(key).hex()})["signer"]


def entries_in(data):
    """The views of the signed entries that some bytes hold: a stored row of a relay, a `log/read`
    answer, or the bytes of a log segment. Other bytes (a sealed file, a manifest, a segment item)
    hold none, and so do entries this build does not understand."""
    try:
        loaded = json.loads(data)
    except ValueError:
        held = segment_views(data) or []
    else:
        if isinstance(loaded, dict):
            # A stored row names its entry; a `log/read` answer tags each item with its `kind`.
            loaded = [loaded["entry"]] if "entry" in loaded else [
                item.get("entry") for item in loaded.get("entries", [])
                if isinstance(item, dict) and item.get("kind") == "entry"]
        if not isinstance(loaded, list):
            return []
        held = [one for one in views(text for text in loaded if isinstance(text, str)) if one is not None]
    return [] if any(one["kind"] == "not_understood" for one in held) else held
