"""Split `gh api --include` stdout into the last HTTP envelope and its body."""

from __future__ import annotations

from datetime import timezone
from email.utils import parsedate_to_datetime
import math
import re
import time


def _uint(text):
    if isinstance(text, str) and re.fullmatch(r"[0-9]{1,12}", text.strip()):
        return int(text.strip())
    return None


def _retry_after_seconds(text, now=None):
    """Parse an integer or HTTP-date Retry-After header as non-negative integer seconds."""
    if not isinstance(text, str):
        return None
    cleaned = text.strip()
    secs = _uint(cleaned)
    if secs is not None:
        return secs
    try:
        parsed = parsedate_to_datetime(cleaned)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    delta = math.ceil(parsed.timestamp() - (time.time() if now is None else now))
    return max(0, min(delta, 10 ** 12))


def _one_envelope(data):
    """One leading HTTP envelope as `(status, headers, rest)`, or None."""
    if not data.startswith(b"HTTP/"):
        return None
    split_at, separator = None, None
    for candidate in (b"\r\n\r\n", b"\n\n"):
        idx = data.find(candidate)
        if idx != -1 and (split_at is None or idx < split_at):
            split_at, separator = idx, candidate
    if split_at is None:
        return None
    head, rest = data[:split_at], data[split_at + len(separator):]
    lines = head.splitlines()
    match = re.match(rb"HTTP/[0-9.]+ ([1-5][0-9]{2})\b", lines[0])
    if not match:
        return None
    status = int(match.group(1))
    headers = {}
    for line in lines[1:]:
        key, sep, value = line.partition(b":")
        if sep:
            headers[key.strip().lower().decode("ascii", errors="replace")] = (
                value.strip().decode("ascii", errors="replace"))
    return status, headers, rest


def _http_envelope_with_status(raw):
    """Status, headers, and body from the last HTTP envelope, or `(None, None, raw)`."""
    if not isinstance(raw, (bytes, bytearray)):
        return None, None, raw
    data = bytes(raw)
    parsed = _one_envelope(data)
    if parsed is None:
        return None, None, raw
    status, headers, rest = parsed
    while True:
        nxt = rest.lstrip(b"\r\n")
        if not nxt.startswith(b"HTTP/"):
            return status, headers, rest
        again = _one_envelope(nxt)
        if again is None:
            return status, headers, rest
        status, headers, rest = again


def _http_envelope(raw):
    """Headers and body from `gh api --include`, or `(None, raw)` when stdout is not an HTTP envelope.

    Redirects and `--include` pagination can print more than one status block. The rate-limit
    headers and the JSON body belong to the last block, not the first.
    """
    _, headers, body = _http_envelope_with_status(raw)
    return headers, body


def _status_line(raw):
    """Numeric HTTP status parsed strictly from the last envelope's status line, or None."""
    status, _, _ = _http_envelope_with_status(raw)
    return status
